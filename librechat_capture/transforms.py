"""Beam transforms and pure helpers for LibreChat Admin Insights tables."""

from __future__ import annotations

import functools
import json
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable

import apache_beam as beam
from apache_beam.transforms.combiners import Top

from librechat_capture.config import ensure_utc
from librechat_capture.hashing import require_hash_secret, user_key

UTC = timezone.utc

# ---------------------------------------------------------------------------
# Pure normalization helpers
# ---------------------------------------------------------------------------


def to_utc(value: Any) -> datetime | None:
    """Normalize MongoDB dates (naive UTC datetimes/dates/ISO strings) to UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if raw.endswith(("Z", "z")):
            raw = raw[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError:
            return None
        return to_utc(parsed)
    return None


def to_day(value: Any) -> date | None:
    ts = to_utc(value)
    return ts.date() if ts is not None else None


def day_midnight_utc(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


def hour_bucket(value: Any) -> datetime | None:
    ts = to_utc(value)
    if ts is None:
        return None
    return ts.replace(minute=0, second=0, microsecond=0)


def hour_key(value: Any) -> str | None:
    """Encode an hourly UTC bucket as a primitive string for Beam shuffles."""
    bucket = hour_bucket(value)
    return bucket.strftime("%Y-%m-%dT%H:%M:%SZ") if bucket is not None else None


def day_key(value: Any) -> str | None:
    """Encode a UTC day as an ISO date string for Beam shuffles."""
    day = to_day(value)
    return day.isoformat() if day is not None else None


def parse_day_key(value: str | None) -> date | None:
    if value is None:
        return None
    return date.fromisoformat(value)


def parse_timestamp_key(value: str | None) -> datetime | None:
    return to_utc(value)


def _in_window_timestamp(value: Any, start: datetime | None, end: datetime | None) -> bool:
    ts = to_utc(value)
    if ts is None:
        return False
    if start is not None and ts < ensure_utc(start):
        return False
    if end is not None and ts >= ensure_utc(end):
        return False
    return True


def _in_window_day(value: Any, start: datetime | None, end: datetime | None) -> bool:
    if value is None:
        return False
    if isinstance(value, datetime):
        ts = to_utc(value)
    elif isinstance(value, date):
        ts = day_midnight_utc(value)
    else:
        day = to_day(value)
        ts = day_midnight_utc(day) if day is not None else None
    if ts is None:
        return False
    if start is not None and ts < ensure_utc(start):
        return False
    if end is not None and ts >= ensure_utc(end):
        return False
    return True


def as_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        try:
            return int(float(str(value).strip()))
        except (TypeError, ValueError):
            return 0


def as_float(value: Any) -> float:
    if value is None or isinstance(value, bool):
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return 0.0


def str_or_none(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text != "" else None


def tenant_of(doc: dict) -> str | None:
    return str_or_none(doc.get("tenantId"))


def valid_user_id(value: Any) -> str | None:
    return str_or_none(value)


def is_user_message(doc: dict) -> bool:
    return bool(doc.get("isCreatedByUser", False))


# ---------------------------------------------------------------------------
# Beam element helpers
# ---------------------------------------------------------------------------


def _doc_timestamp_in_range(doc, *, field, start, end):
    return _in_window_timestamp(doc.get(field), start, end)


def _doc_day_in_range(doc, *, field, start, end):
    return _in_window_day(doc.get(field), start, end)


def _filter_timestamp(pcoll, field, start, end, label):
    predicate = functools.partial(
        _doc_timestamp_in_range, field=field, start=start, end=end
    )
    return pcoll | label >> beam.Filter(predicate)


def _filter_day(pcoll, field, start, end, label):
    predicate = functools.partial(
        _doc_day_in_range, field=field, start=start, end=end
    )
    return pcoll | label >> beam.Filter(predicate)


def _filter_timestamp_if_window(pcoll, field, start, end, label):
    if start is None and end is None:
        return pcoll
    return _filter_timestamp(pcoll, field, start, end, label)


def _is_assistant_message(doc) -> bool:
    return not is_user_message(doc)


# ---------------------------------------------------------------------------
# Activity metrics (4.1)
# ---------------------------------------------------------------------------


class _ActivityCombineFn(beam.CombineFn):
    """Combine message activity and new-user events keyed by tenant/bucket."""

    def create_accumulator(self):
        return {
            "messages": 0,
            "user_messages": 0,
            "assistant_messages": 0,
            "new_users": 0,
            "users": set(),
            "conversations": set(),
        }

    def add_input(self, accumulator, element):
        tag = element[0]
        if tag == "message":
            _, is_user, user_id, conversation_id = element
            accumulator["messages"] += 1
            if is_user:
                accumulator["user_messages"] += 1
            else:
                accumulator["assistant_messages"] += 1
            if user_id:
                accumulator["users"].add(user_id)
            if conversation_id:
                accumulator["conversations"].add(conversation_id)
        elif tag == "new_user":
            accumulator["new_users"] += 1
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["messages"] += acc["messages"]
            merged["user_messages"] += acc["user_messages"]
            merged["assistant_messages"] += acc["assistant_messages"]
            merged["new_users"] += acc["new_users"]
            merged["users"].update(acc["users"])
            merged["conversations"].update(acc["conversations"])
        return merged

    def extract_output(self, accumulator):
        return {
            "messages": accumulator["messages"],
            "user_messages": accumulator["user_messages"],
            "assistant_messages": accumulator["assistant_messages"],
            "new_users": accumulator["new_users"],
            "active_users": len(accumulator["users"]),
            "conversations": len(accumulator["conversations"]),
        }


def _activity_message_element(doc: dict):
    return (
        "message",
        is_user_message(doc),
        valid_user_id(doc.get("user")),
        str_or_none(doc.get("conversationId")),
    )


def _new_user_element(doc: dict):
    return ("new_user",)


def _activity_hourly_kv(doc: dict):
    bucket = hour_key(doc.get("createdAt"))
    tenant = tenant_of(doc)
    return (tenant, bucket), _activity_message_element(doc)


def _activity_daily_message_kv(doc: dict):
    day = day_key(doc.get("createdAt"))
    return (tenant_of(doc), day), _activity_message_element(doc)


def _activity_daily_user_kv(doc: dict):
    day = day_key(doc.get("createdAt"))
    return (tenant_of(doc), day), _new_user_element(doc)


def _activity_hourly_row(item: dict):
    (tenant, bucket_key), agg = item
    return {
        "tenant_id": tenant,
        "bucket_start_utc": parse_timestamp_key(bucket_key),
        "messages": agg["messages"],
        "user_messages": agg["user_messages"],
        "assistant_messages": agg["assistant_messages"],
        "active_users": agg["active_users"],
        "conversations": agg["conversations"],
    }


def activity_hourly(
    messages,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Build activity_hourly rows from projected message documents."""
    filtered = _filter_timestamp(
        messages, "createdAt", start, end, "activity_hourly filter window"
    )
    combined = (
        filtered
        | "activity_hourly key" >> beam.Map(_activity_hourly_kv)
        | "activity_hourly combine" >> beam.CombinePerKey(_ActivityCombineFn())
    )
    return combined | "activity_hourly rows" >> beam.Map(_activity_hourly_row)


def _activity_daily_row(item: dict):
    (tenant, day_str), agg = item
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "messages": agg["messages"],
        "user_messages": agg["user_messages"],
        "assistant_messages": agg["assistant_messages"],
        "active_users": agg["active_users"],
        "conversations": agg["conversations"],
        "new_users": agg["new_users"],
    }


def activity_daily(
    messages,
    users,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Build activity_daily rows from messages plus user account creations."""
    filtered_messages = _filter_timestamp(
        messages, "createdAt", start, end, "activity_daily filter messages window"
    )
    filtered_users = _filter_timestamp(
        users, "createdAt", start, end, "activity_daily filter users window"
    )
    message_kv = filtered_messages | "activity_daily message key" >> beam.Map(
        _activity_daily_message_kv
    )
    user_kv = filtered_users | "activity_daily user key" >> beam.Map(
        _activity_daily_user_kv
    )
    combined = (
        (message_kv, user_kv)
        | "activity_daily flatten" >> beam.Flatten()
        | "activity_daily combine" >> beam.CombinePerKey(_ActivityCombineFn())
    )
    return combined | "activity_daily rows" >> beam.Map(_activity_daily_row)


# ---------------------------------------------------------------------------
# Messages breakdown (4.2)
# ---------------------------------------------------------------------------


class _MessagesCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return (0, 0)

    def add_input(self, accumulator, element):
        return (accumulator[0] + element[0], accumulator[1] + element[1])

    def merge_accumulators(self, accumulators):
        count = sum(acc[0] for acc in accumulators)
        tokens = sum(acc[1] for acc in accumulators)
        return (count, tokens)

    def extract_output(self, accumulator):
        return accumulator


def _messages_daily_kv(doc: dict):
    key = (
        tenant_of(doc),
        day_key(doc.get("createdAt")),
        str_or_none(doc.get("endpoint")),
        str_or_none(doc.get("model")),
        is_user_message(doc),
    )
    return key, (1, as_int(doc.get("tokenCount")))


def _messages_daily_row(item: dict):
    (tenant, day_str, endpoint, model, is_created_by_user), (count, tokens) = item
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "endpoint": endpoint,
        "model": model,
        "is_created_by_user": is_created_by_user,
        "message_count": count,
        "token_count": tokens,
    }


def messages_daily(
    messages,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Build messages_daily rows grouped by day/endpoint/model/sender type."""
    filtered = _filter_timestamp(
        messages, "createdAt", start, end, "messages_daily filter window"
    )
    combined = (
        filtered
        | "messages_daily key" >> beam.Map(_messages_daily_kv)
        | "messages_daily combine" >> beam.CombinePerKey(_MessagesCombineFn())
    )
    return combined | "messages_daily rows" >> beam.Map(_messages_daily_row)


# ---------------------------------------------------------------------------
# Spend metrics (4.3)
# ---------------------------------------------------------------------------


class _SpendCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return (0.0, 0.0, 0, 0, 0)

    def add_input(self, accumulator, element):
        return (
            accumulator[0] + element[0],
            accumulator[1] + element[1],
            accumulator[2] + element[2],
            accumulator[3] + element[3],
            accumulator[4] + element[4],
        )

    def merge_accumulators(self, accumulators):
        return (
            sum(acc[0] for acc in accumulators),
            sum(acc[1] for acc in accumulators),
            sum(acc[2] for acc in accumulators),
            sum(acc[3] for acc in accumulators),
            sum(acc[4] for acc in accumulators),
        )

    def extract_output(self, accumulator):
        return accumulator


def _spend_daily_kv(doc: dict):
    key = (
        tenant_of(doc),
        day_key(doc.get("createdAt")),
        str_or_none(doc.get("model")),
        str_or_none(doc.get("context")),
        str_or_none(doc.get("tokenType")),
    )
    value = (
        as_float(doc.get("rawAmount")),
        as_float(doc.get("tokenValue")),
        as_int(doc.get("inputTokens")),
        as_int(doc.get("writeTokens")),
        as_int(doc.get("readTokens")),
    )
    return key, value


def _spend_daily_row(item: dict):
    (tenant, day_str, model, context, token_type), sums = item
    raw_amount_sum, token_value_sum, input_tokens, write_tokens, read_tokens = sums
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "model": model,
        "context": context,
        "token_type": token_type,
        "raw_amount_sum": raw_amount_sum,
        "token_value_sum": token_value_sum,
        "spend_usd": token_value_sum * 1e-6,
        "input_tokens": input_tokens,
        "write_tokens": write_tokens,
        "read_tokens": read_tokens,
    }


def spend_daily(
    transactions,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Build spend_daily rows from projected token transactions."""
    filtered = _filter_timestamp(
        transactions, "createdAt", start, end, "spend_daily filter window"
    )
    combined = (
        filtered
        | "spend_daily key" >> beam.Map(_spend_daily_kv)
        | "spend_daily combine" >> beam.CombinePerKey(_SpendCombineFn())
    )
    return combined | "spend_daily rows" >> beam.Map(_spend_daily_row)


# ---------------------------------------------------------------------------
# Agent usage metrics (4.4)
# ---------------------------------------------------------------------------


class _AgentUsageCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return {"messages": 0, "users": set(), "conversations": set()}

    def add_input(self, accumulator, element):
        _, user_id, conversation_id = element
        accumulator["messages"] += 1
        if user_id:
            accumulator["users"].add(user_id)
        if conversation_id:
            accumulator["conversations"].add(conversation_id)
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["messages"] += acc["messages"]
            merged["users"].update(acc["users"])
            merged["conversations"].update(acc["conversations"])
        return merged

    def extract_output(self, accumulator):
        return {
            "messages": accumulator["messages"],
            "active_users": len(accumulator["users"]),
            "conversations": len(accumulator["conversations"]),
        }


def _agent_message_kv(doc: dict):
    tenant = tenant_of(doc)
    conversation_id = str_or_none(doc.get("conversationId"))
    day = day_key(doc.get("createdAt"))
    user_id = valid_user_id(doc.get("user"))
    return (tenant, conversation_id), (day, user_id, conversation_id)


def _agent_conversation_kv(doc: dict):
    tenant = tenant_of(doc)
    conversation_id = str_or_none(doc.get("conversationId"))
    agent_id = str_or_none(doc.get("agent_id"))
    return (tenant, conversation_id), (agent_id,)


def _agent_usage_join(kv):
    (tenant, _conversation_key), grouped = kv
    conversations = list(grouped["conversations"])
    agent_id = None
    for (candidate,) in conversations:
        if candidate is not None:
            agent_id = candidate
            break
    for day, user_id, conversation_id in grouped["messages"]:
        yield (tenant, day, agent_id), ("message", user_id, conversation_id)


def _agent_usage_row(item: dict):
    (tenant, day_str, agent_id), agg = item
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "agent_id": agent_id,
        "conversations": agg["conversations"],
        "messages": agg["messages"],
        "active_users": agg["active_users"],
    }


def agent_usage_daily(
    messages,
    conversations,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Join messages to conversations and aggregate usage per day/agent."""
    filtered_messages = _filter_timestamp(
        messages, "createdAt", start, end, "agent_usage_daily filter messages window"
    )
    filtered_conversations = _filter_timestamp_if_window(
        conversations,
        "createdAt",
        start,
        end,
        "agent_usage_daily filter conversations window",
    )
    message_kv = filtered_messages | "agent_usage_daily message key" >> beam.Map(
        _agent_message_kv
    )
    conversation_kv = filtered_conversations | "agent_usage_daily conversation key" >> beam.Map(
        _agent_conversation_kv
    )
    joined = (
        {"messages": message_kv, "conversations": conversation_kv}
        | "agent_usage_daily join" >> beam.CoGroupByKey()
        | "agent_usage_daily attribute" >> beam.FlatMap(_agent_usage_join)
    )
    combined = (
        joined
        | "agent_usage_daily combine" >> beam.CombinePerKey(_AgentUsageCombineFn())
    )
    return combined | "agent_usage_daily rows" >> beam.Map(_agent_usage_row)


# ---------------------------------------------------------------------------
# Quality metrics (4.5)
# ---------------------------------------------------------------------------


def _quality_message_element(doc: dict):
    feedback = doc.get("feedback")
    rating = None
    tag = None
    if isinstance(feedback, dict):
        rating = feedback.get("rating")
        tag = feedback.get("tag")
    finish_reason = doc.get("finish_reason")
    if finish_reason is not None:
        finish_reason = str(finish_reason)
        if finish_reason == "":
            finish_reason = None
    return (
        bool(doc.get("error")),
        bool(doc.get("unfinished")),
        rating,
        tag,
        finish_reason,
    )


class _QualityCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return {
            "responses": 0,
            "errors": 0,
            "unfinished": 0,
            "thumbs_up": 0,
            "thumbs_down": 0,
            "feedback_total": 0,
            "finish_reasons": Counter(),
        }

    def add_input(self, accumulator, element):
        error, unfinished, rating, tag, finish_reason = element
        accumulator["responses"] += 1
        if error:
            accumulator["errors"] += 1
        if unfinished:
            accumulator["unfinished"] += 1
        if rating == "thumbsUp":
            accumulator["thumbs_up"] += 1
        elif rating == "thumbsDown":
            accumulator["thumbs_down"] += 1
        if rating in ("thumbsUp", "thumbsDown") or (tag not in (None, "")):
            accumulator["feedback_total"] += 1
        if finish_reason:
            accumulator["finish_reasons"][finish_reason] += 1
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["responses"] += acc["responses"]
            merged["errors"] += acc["errors"]
            merged["unfinished"] += acc["unfinished"]
            merged["thumbs_up"] += acc["thumbs_up"]
            merged["thumbs_down"] += acc["thumbs_down"]
            merged["feedback_total"] += acc["feedback_total"]
            merged["finish_reasons"].update(acc["finish_reasons"])
        return merged

    def extract_output(self, accumulator):
        reasons = {
            str(key): int(value)
            for key, value in sorted(accumulator["finish_reasons"].items())
        }
        return {
            "responses": accumulator["responses"],
            "errors": accumulator["errors"],
            "unfinished": accumulator["unfinished"],
            "thumbs_up": accumulator["thumbs_up"],
            "thumbs_down": accumulator["thumbs_down"],
            "feedback_total": accumulator["feedback_total"],
            "finish_reasons_json": json.dumps(
                reasons, separators=(",", ":"), ensure_ascii=False
            ),
        }


def _quality_daily_kv(doc: dict):
    key = (
        tenant_of(doc),
        day_key(doc.get("createdAt")),
        str_or_none(doc.get("endpoint")),
        str_or_none(doc.get("model")),
    )
    return key, _quality_message_element(doc)


def _quality_daily_row(item: dict):
    (tenant, day_str, endpoint, model), agg = item
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "endpoint": endpoint,
        "model": model,
        "responses": agg["responses"],
        "errors": agg["errors"],
        "unfinished": agg["unfinished"],
        "thumbs_up": agg["thumbs_up"],
        "thumbs_down": agg["thumbs_down"],
        "feedback_total": agg["feedback_total"],
        "finish_reasons_json": agg["finish_reasons_json"],
    }


def quality_daily(
    messages,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Build quality_daily rows from assistant messages."""
    filtered = _filter_timestamp(
        messages, "createdAt", start, end, "quality_daily filter window"
    )
    assistant_only = filtered | "quality_daily assistant filter" >> beam.Filter(
        _is_assistant_message
    )
    combined = (
        assistant_only
        | "quality_daily key" >> beam.Map(_quality_daily_kv)
        | "quality_daily combine" >> beam.CombinePerKey(_QualityCombineFn())
    )
    return combined | "quality_daily rows" >> beam.Map(_quality_daily_row)


# ---------------------------------------------------------------------------
# People snapshots (5.2)
# ---------------------------------------------------------------------------

GONE_QUIET_DAYS = 28


def timestamp_sort_key(value: Any) -> str | None:
    """Fixed-width UTC timestamp string suitable for lexicographic shuffles."""
    ts = to_utc(value)
    if ts is None:
        return None
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _has_valid_user(doc) -> bool:
    return valid_user_id(doc.get("user")) is not None


def _has_conversation_id(doc) -> bool:
    return str_or_none(doc.get("conversationId")) is not None


class _TopUsersCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return {"messages": 0, "conversations": set()}

    def add_input(self, accumulator, element):
        accumulator["messages"] += 1
        if element:
            accumulator["conversations"].add(element)
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["messages"] += acc["messages"]
            merged["conversations"].update(acc["conversations"])
        return merged

    def extract_output(self, accumulator):
        return {
            "messages": accumulator["messages"],
            "conversations": len(accumulator["conversations"]),
        }


def _top_users_kv(doc: dict, *, secret: str):
    tenant = tenant_of(doc)
    hashed = user_key(secret, valid_user_id(doc.get("user")))
    conversation_id = str_or_none(doc.get("conversationId"))
    return (tenant, hashed), conversation_id


def _top_users_row(item: dict):
    (tenant, hashed), agg = item
    return {
        "tenant_id": tenant,
        "user_key": hashed,
        "messages": agg["messages"],
        "conversations": agg["conversations"],
    }


def top_users(
    messages,
    *,
    secret: str,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Aggregate messages and distinct conversations per hashed user key."""
    require_hash_secret(secret)
    filtered = _filter_timestamp(
        messages, "createdAt", start, end, "top_users filter window"
    )
    eligible = filtered | "top_users user filter" >> beam.Filter(_has_valid_user)
    keyed = eligible | "top_users key" >> beam.Map(
        functools.partial(_top_users_kv, secret=secret)
    )
    combined = keyed | "top_users combine" >> beam.CombinePerKey(
        _TopUsersCombineFn()
    )
    return combined | "top_users rows" >> beam.Map(_top_users_row)


class _MaxTimestampCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return None

    def add_input(self, accumulator, element):
        if element is None:
            return accumulator
        if accumulator is None or element > accumulator:
            return element
        return accumulator

    def merge_accumulators(self, accumulators):
        best = None
        for acc in accumulators:
            if acc is not None and (best is None or acc > best):
                best = acc
        return best

    def extract_output(self, accumulator):
        return accumulator


def _gone_quiet_kv(doc: dict, *, secret: str):
    tenant = tenant_of(doc)
    hashed = user_key(secret, valid_user_id(doc.get("user")))
    return (tenant, hashed), timestamp_sort_key(doc.get("createdAt"))


def _is_gone_quiet(item, *, start: datetime, end: datetime) -> bool:
    _key, last_ts = item
    last = parse_timestamp_key(last_ts)
    if last is None:
        return False
    reaches_28_days = last + timedelta(days=GONE_QUIET_DAYS)
    return ensure_utc(start) <= reaches_28_days < ensure_utc(end)


def _gone_quiet_row(item: dict):
    (tenant, hashed), last_ts = item
    return {
        "tenant_id": tenant,
        "user_key": hashed,
        "last_message_at_utc": parse_timestamp_key(last_ts),
    }


def gone_quiet_users(
    messages,
    *,
    secret: str,
    start: datetime,
    end: datetime,
):
    """Find users whose last in-window message reaches 28 days old in [start, end)."""
    require_hash_secret(secret)
    if start is None or end is None:
        raise ValueError("gone_quiet_users requires start and end")
    filtered = _filter_timestamp(
        messages, "createdAt", start, end, "gone_quiet_users filter window"
    )
    eligible = filtered | "gone_quiet_users user filter" >> beam.Filter(_has_valid_user)
    keyed = eligible | "gone_quiet_users key" >> beam.Map(
        functools.partial(_gone_quiet_kv, secret=secret)
    )
    latest = keyed | "gone_quiet_users latest" >> beam.CombinePerKey(
        _MaxTimestampCombineFn()
    )
    quiet = latest | "gone_quiet_users threshold" >> beam.Filter(
        functools.partial(_is_gone_quiet, start=start, end=end)
    )
    return quiet | "gone_quiet_users rows" >> beam.Map(_gone_quiet_row)


class _LatestConversationMessagesCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return {
            "message_count": 0,
            "token_count": 0,
            "last_ts": None,
            "user_key": None,
        }

    def add_input(self, accumulator, element):
        ts, tokens, hashed = element
        accumulator["message_count"] += 1
        accumulator["token_count"] += tokens
        candidate = (ts or "", hashed or "")
        current = (accumulator["last_ts"] or "", accumulator["user_key"] or "")
        if accumulator["last_ts"] is None or candidate > current:
            accumulator["last_ts"] = ts
            accumulator["user_key"] = hashed
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["message_count"] += acc["message_count"]
            merged["token_count"] += acc["token_count"]
            candidate = (acc["last_ts"] or "", acc["user_key"] or "")
            current = (merged["last_ts"] or "", merged["user_key"] or "")
            if acc["last_ts"] is not None and (
                merged["last_ts"] is None or candidate > current
            ):
                merged["last_ts"] = acc["last_ts"]
                merged["user_key"] = acc["user_key"]
        return merged

    def extract_output(self, accumulator):
        return dict(accumulator)


def _latest_conversation_message_kv(doc: dict, *, secret: str):
    tenant = tenant_of(doc)
    conversation_id = str_or_none(doc.get("conversationId"))
    raw_user = valid_user_id(doc.get("user"))
    hashed = user_key(secret, raw_user) if raw_user is not None else None
    value = (
        timestamp_sort_key(doc.get("createdAt")),
        as_int(doc.get("tokenCount")),
        hashed,
    )
    return (tenant, conversation_id), value


def _latest_conversation_metadata_kv(doc: dict):
    tenant = tenant_of(doc)
    conversation_id = str_or_none(doc.get("conversationId"))
    is_temporary = doc.get("isTemporary")
    is_temporary_value = None if is_temporary is None else bool(is_temporary)
    value = (
        timestamp_sort_key(doc.get("createdAt")),
        timestamp_sort_key(doc.get("updatedAt")),
        is_temporary_value,
    )
    return (tenant, conversation_id), value


def _latest_conversations_join(kv):
    (tenant, conversation_id), grouped = kv
    summaries = list(grouped["messages"])
    if not summaries:
        return
    summary = summaries[0]
    conversations = list(grouped["conversations"])
    if conversations:
        created_ts, updated_ts, is_temporary = conversations[0]
    else:
        created_ts, updated_ts, is_temporary = None, None, None
    yield {
        "tenant_id": tenant,
        "conversation_id": conversation_id,
        "user_key": summary["user_key"],
        "created_at_ts": created_ts,
        "updated_at_ts": updated_ts,
        "last_message_at_ts": summary["last_ts"],
        "message_count": summary["message_count"],
        "token_count": summary["token_count"],
        "is_temporary": is_temporary,
    }


def _latest_conversation_top_keyed(row: dict):
    return (row["tenant_id"] or "", row)


def _latest_conversation_order_key(row: dict):
    return (row["last_message_at_ts"] or "", row["conversation_id"] or "")


def _latest_conversation_flatten(item):
    return item[1]


def _latest_conversation_final_row(row: dict):
    return {
        "tenant_id": row["tenant_id"],
        "conversation_id": row["conversation_id"],
        "user_key": row["user_key"],
        "created_at_utc": parse_timestamp_key(row["created_at_ts"]),
        "updated_at_utc": parse_timestamp_key(row["updated_at_ts"]),
        "last_message_at_utc": parse_timestamp_key(row["last_message_at_ts"]),
        "message_count": row["message_count"],
        "token_count": row["token_count"],
        "is_temporary": row["is_temporary"],
    }


def latest_conversations(
    messages,
    conversations,
    *,
    secret: str,
    limit: int,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Aggregate latest conversation metadata per tenant, ordered and capped."""
    require_hash_secret(secret)
    if not isinstance(limit, int) or limit < 1:
        raise ValueError("latest_conversations limit must be a positive integer")
    filtered_messages = _filter_timestamp(
        messages, "createdAt", start, end, "latest_conversations filter messages window"
    )
    eligible = filtered_messages | "latest_conversations conversation filter" >> beam.Filter(
        _has_conversation_id
    )
    message_kv = eligible | "latest_conversations message key" >> beam.Map(
        functools.partial(_latest_conversation_message_kv, secret=secret)
    )
    message_summaries = message_kv | "latest_conversations message combine" >> beam.CombinePerKey(
        _LatestConversationMessagesCombineFn()
    )
    conversation_kv = conversations | "latest_conversations metadata key" >> beam.Map(
        _latest_conversation_metadata_kv
    )
    joined = (
        {"messages": message_summaries, "conversations": conversation_kv}
        | "latest_conversations join" >> beam.CoGroupByKey()
        | "latest_conversations join rows" >> beam.FlatMap(_latest_conversations_join)
    )
    top = (
        joined
        | "latest_conversations top key" >> beam.Map(_latest_conversation_top_keyed)
        | "latest_conversations top" >> Top.PerKey(
            limit, key=_latest_conversation_order_key, reverse=False
        )
        | "latest_conversations flatten" >> beam.FlatMap(_latest_conversation_flatten)
    )
    return top | "latest_conversations rows" >> beam.Map(_latest_conversation_final_row)


# ---------------------------------------------------------------------------
# Usage stats tables (6.1, 6.2)
# ---------------------------------------------------------------------------

TOOL_RESULT_COUNTER_FIELDS: tuple[str, ...] = (
    "failed", "timeout", "empty", "unstarted", "exit",
)

TOOL_CALL_OUTCOME_COUNTER_FIELDS: tuple[str, ...] = (
    "failed", "timeout", "empty", "unstarted", "exit", "auth", "denied",
    "rate", "network", "input", "busy", "space", "other", "rated", "cut_off",
    "nothing_relevant", "wrong_target",
)


def split_call_item_id(value: Any) -> tuple[str | None, str | None]:
    """Split a kind='call' itemId ``<agentId>/<tool>`` on the first slash."""
    text = str_or_none(value)
    if text is None:
        return None, None
    if "/" in text:
        agent, tool = text.split("/", 1)
    else:
        agent, tool = "", text
    return str_or_none(agent), str_or_none(tool)


def _is_item_usage_row(doc) -> bool:
    kind = str_or_none(doc.get("kind"))
    return kind not in ("tool", "call")


def _is_tool_result_row(doc) -> bool:
    return str_or_none(doc.get("kind")) == "tool"


def _is_tool_call_row(doc) -> bool:
    return str_or_none(doc.get("kind")) == "call"


class _ItemUsageCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return {"uses": 0, "failed": 0, "actors": set()}

    def add_input(self, accumulator, element):
        uses, failed, actor = element
        accumulator["uses"] += uses
        accumulator["failed"] += failed
        if uses > 0 and actor:
            accumulator["actors"].add(actor)
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["uses"] += acc["uses"]
            merged["failed"] += acc["failed"]
            merged["actors"].update(acc["actors"])
        return merged

    def extract_output(self, accumulator):
        return {
            "uses": accumulator["uses"],
            "failed": accumulator["failed"],
            "active_users": len(accumulator["actors"]),
        }


def _item_usage_kv(doc: dict):
    key = (
        tenant_of(doc),
        day_key(doc.get("day")),
        str_or_none(doc.get("kind")),
        str_or_none(doc.get("itemId")),
    )
    actor = str_or_none(doc.get("actor"))
    value = (
        as_int(doc.get("uses")),
        as_int(doc.get("failed")),
        actor,
    )
    return key, value


def _item_usage_row(item: dict):
    (tenant, day_str, kind, item_id), agg = item
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "kind": kind,
        "item_id": item_id,
        "uses": agg["uses"],
        "failed": agg["failed"],
        "active_users": agg["active_users"],
    }


def item_usage_daily(
    itemusages,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Aggregate non-tool/non-call item usage rows, dropping actor after counting."""
    filtered = _filter_day(itemusages, "day", start, end, "item_usage_daily filter window")
    eligible = filtered | "item_usage_daily kind filter" >> beam.Filter(_is_item_usage_row)
    combined = (
        eligible
        | "item_usage_daily key" >> beam.Map(_item_usage_kv)
        | "item_usage_daily combine" >> beam.CombinePerKey(_ItemUsageCombineFn())
    )
    return combined | "item_usage_daily rows" >> beam.Map(_item_usage_row)


class _ToolResultsCombineFn(beam.CombineFn):
    def create_accumulator(self):
        return {
            "calls": 0,
            "failed": 0,
            "timeout": 0,
            "empty": 0,
            "unstarted": 0,
            "exit": 0,
            "actors": set(),
        }

    def add_input(self, accumulator, element):
        uses, actor = element[0], element[6]
        accumulator["calls"] += uses
        accumulator["failed"] += element[1]
        accumulator["timeout"] += element[2]
        accumulator["empty"] += element[3]
        accumulator["unstarted"] += element[4]
        accumulator["exit"] += element[5]
        if uses > 0 and actor:
            accumulator["actors"].add(actor)
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            merged["calls"] += acc["calls"]
            merged["failed"] += acc["failed"]
            merged["timeout"] += acc["timeout"]
            merged["empty"] += acc["empty"]
            merged["unstarted"] += acc["unstarted"]
            merged["exit"] += acc["exit"]
            merged["actors"].update(acc["actors"])
        return merged

    def extract_output(self, accumulator):
        return {
            "calls": accumulator["calls"],
            "active_users": len(accumulator["actors"]),
            "failed": accumulator["failed"],
            "timeout": accumulator["timeout"],
            "empty": accumulator["empty"],
            "unstarted": accumulator["unstarted"],
            "exit": accumulator["exit"],
        }


def _tool_results_kv(doc: dict):
    key = (
        tenant_of(doc),
        day_key(doc.get("day")),
        str_or_none(doc.get("itemId")),
    )
    value = (
        as_int(doc.get("uses")),
        as_int(doc.get("failed")),
        as_int(doc.get("timeout")),
        as_int(doc.get("empty")),
        as_int(doc.get("unstarted")),
        as_int(doc.get("exit")),
        str_or_none(doc.get("actor")),
    )
    return key, value


def _tool_results_row(item: dict):
    (tenant, day_str, tool_id), agg = item
    return {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "tool_id": tool_id,
        "calls": agg["calls"],
        "active_users": agg["active_users"],
        "failed": agg["failed"],
        "timeout": agg["timeout"],
        "empty": agg["empty"],
        "unstarted": agg["unstarted"],
        "exit": agg["exit"],
    }


def tool_results_daily(
    itemusages,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Aggregate kind='tool' usage rows per day/tool, dropping actor."""
    filtered = _filter_day(itemusages, "day", start, end, "tool_results_daily filter window")
    eligible = filtered | "tool_results_daily kind filter" >> beam.Filter(_is_tool_result_row)
    combined = (
        eligible
        | "tool_results_daily key" >> beam.Map(_tool_results_kv)
        | "tool_results_daily combine" >> beam.CombinePerKey(_ToolResultsCombineFn())
    )
    return combined | "tool_results_daily rows" >> beam.Map(_tool_results_row)


class _CounterSumCombineFn(beam.CombineFn):
    def __init__(self, fields: tuple[str, ...]):
        self.fields = tuple(fields)

    def create_accumulator(self):
        return {field: 0 for field in self.fields}

    def add_input(self, accumulator, element):
        for field in self.fields:
            accumulator[field] += element.get(field, 0)
        return accumulator

    def merge_accumulators(self, accumulators):
        merged = self.create_accumulator()
        for acc in accumulators:
            for field in self.fields:
                merged[field] += acc[field]
        return merged

    def extract_output(self, accumulator):
        return dict(accumulator)


def _tool_call_outcomes_kv(doc: dict):
    agent_id, tool_id = split_call_item_id(doc.get("itemId"))
    key = (
        tenant_of(doc),
        day_key(doc.get("day")),
        agent_id,
        tool_id,
    )
    value = {"calls": as_int(doc.get("uses"))}
    for field in TOOL_CALL_OUTCOME_COUNTER_FIELDS:
        value[field] = as_int(doc.get(field))
    return key, value


def _tool_call_outcomes_row(item: dict):
    (tenant, day_str, agent_id, tool_id), agg = item
    row = {
        "tenant_id": tenant,
        "day": parse_day_key(day_str),
        "agent_id": agent_id,
        "tool_id": tool_id,
        "calls": agg["calls"],
    }
    for field in TOOL_CALL_OUTCOME_COUNTER_FIELDS:
        row[field] = agg[field]
    return row


def tool_call_outcomes_daily(
    itemusages,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
):
    """Aggregate kind='call' rows split into agent/tool outcome counters."""
    filtered = _filter_day(
        itemusages, "day", start, end, "tool_call_outcomes_daily filter window"
    )
    eligible = filtered | "tool_call_outcomes_daily kind filter" >> beam.Filter(
        _is_tool_call_row
    )
    combined = (
        eligible
        | "tool_call_outcomes_daily key" >> beam.Map(_tool_call_outcomes_kv)
        | "tool_call_outcomes_daily combine" >> beam.CombinePerKey(
            _CounterSumCombineFn(("calls", *TOOL_CALL_OUTCOME_COUNTER_FIELDS))
        )
    )
    return combined | "tool_call_outcomes_daily rows" >> beam.Map(
        _tool_call_outcomes_row
    )


def map_usage_coverage_row(row: dict) -> dict:
    retention = row.get("retentionDays")
    return {
        "tenant_id": tenant_of(row),
        "since": to_utc(row.get("since")),
        "tools_since": to_utc(row.get("tools")),
        "calls_since": to_utc(row.get("calls")),
        "retention_days": as_int(retention) if retention is not None else None,
    }


def usage_coverage(coverage_rows):
    """Map preflight usagecoverages documents to the usage_coverage table."""
    return coverage_rows | "usage_coverage map" >> beam.Map(map_usage_coverage_row)
