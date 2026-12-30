from __future__ import annotations

import json
from datetime import date, datetime, timezone

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline
from apache_beam.testing.util import assert_that, equal_to, is_empty
from apache_beam.transforms.combiners import ToList

from librechat_capture import transforms

UTC = timezone.utc
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 1, 3, tzinfo=UTC)


def _dt(day, hour=0, minute=0, second=0, tz=UTC):
    return datetime(2026, 1, day, hour, minute, second, tzinfo=tz)


def _sort_key(row, keys):
    return tuple(
        (value is not None, str(value))
        for value in (row.get(key) for key in keys)
    )


def _sorted_pcoll(pcoll, keys, label="sorted"):
    return (
        pcoll
        | f"{label} list" >> ToList()
        | f"{label} sort" >> beam.Map(
            lambda rows: sorted(rows, key=lambda row: _sort_key(row, keys))
        )
    )


def _sorted_rows(rows, keys):
    return sorted(rows, key=lambda row: _sort_key(row, keys))


def _msg(
    created_at,
    *,
    tenant="t1",
    user="u1",
    conversation="c1",
    is_user=False,
    token_count=None,
    endpoint=None,
    model=None,
    error=None,
    unfinished=None,
    finish_reason=None,
    feedback=None,
):
    return {
        "createdAt": created_at,
        "tenantId": tenant,
        "user": user,
        "conversationId": conversation,
        "isCreatedByUser": is_user,
        "tokenCount": token_count,
        "endpoint": endpoint,
        "model": model,
        "error": error,
        "unfinished": unfinished,
        "finish_reason": finish_reason,
        "feedback": feedback,
    }


def test_normalization_helpers_treat_naive_datetimes_as_utc():
    naive = datetime(2026, 1, 1, 23, 59, 59, 999999)
    assert transforms.to_utc(naive) == naive.replace(tzinfo=UTC)
    assert transforms.to_day(naive) == date(2026, 1, 1)
    assert transforms.hour_bucket(naive) == datetime(2026, 1, 1, 23, tzinfo=UTC)
    assert transforms.to_utc("2026-01-01T01:00:00Z") == datetime(2026, 1, 1, 1, tzinfo=UTC)
    assert transforms.to_utc(date(2026, 1, 2)) == datetime(2026, 1, 2, tzinfo=UTC)
    assert transforms.to_utc(None) is None
    assert transforms.to_day("not-a-date") is None
    assert transforms.as_int(None) == 0
    assert transforms.as_int("12") == 12
    assert transforms.as_float(None) == 0.0
    assert transforms.as_float("1.5") == 1.5
    assert transforms.str_or_none("") is None
    assert transforms.str_or_none(None) is None
    assert transforms.str_or_none(0) == "0"


def test_activity_hourly_buckets_utc_counts_distincts_and_window_boundaries():
    messages = [
        _msg(_dt(1, 0, 59, 59), user="u1", conversation="c1", is_user=True),
        _msg(_dt(1, 1, 0, 0), user="u2", conversation="c2", is_user=False),
        _msg(_dt(1, 1, 30, 0), user="u1", conversation="c1", is_user=True),
        _msg(_dt(2, 23, 59, 59), user="u1", conversation="c3", is_user=False),
        _msg(_dt(1, 1, 15, 0), tenant="t2", user="u3", conversation="c4", is_user=False),
        # Missing user/conversation still counts as a message but not as distincts.
        _msg(_dt(2, 5, 0, 0), tenant="t2", user=None, conversation=None, is_user=False),
        # Outside the [start, end) window.
        _msg(_dt(1, 0, 0, 0) - (END - START), user="u9", conversation="c9"),
        _msg(END, user="u9", conversation="c9"),
    ]
    expected = [
        {
            "tenant_id": "t1",
            "bucket_start_utc": _dt(1, 0),
            "messages": 1, "user_messages": 1, "assistant_messages": 0,
            "active_users": 1, "conversations": 1,
        },
        {
            "tenant_id": "t1",
            "bucket_start_utc": _dt(1, 1),
            "messages": 2, "user_messages": 1, "assistant_messages": 1,
            "active_users": 2, "conversations": 2,
        },
        {
            "tenant_id": "t1",
            "bucket_start_utc": _dt(2, 23),
            "messages": 1, "user_messages": 0, "assistant_messages": 1,
            "active_users": 1, "conversations": 1,
        },
        {
            "tenant_id": "t2",
            "bucket_start_utc": _dt(1, 1),
            "messages": 1, "user_messages": 0, "assistant_messages": 1,
            "active_users": 1, "conversations": 1,
        },
        {
            "tenant_id": "t2",
            "bucket_start_utc": _dt(2, 5),
            "messages": 1, "user_messages": 0, "assistant_messages": 1,
            "active_users": 0, "conversations": 0,
        },
    ]
    keys = ["tenant_id", "bucket_start_utc"]
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.activity_hourly(source, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_activity_daily_includes_new_users_even_on_days_without_messages():
    messages = [
        _msg(_dt(1, 0, 59, 59), user="u1", conversation="c1", is_user=True),
        _msg(_dt(1, 1, 0, 0), user="u2", conversation="c2", is_user=False),
        _msg(_dt(1, 1, 30, 0), user="u1", conversation="c1", is_user=True),
        _msg(_dt(2, 23, 59, 59), user="u1", conversation="c3", is_user=False),
        _msg(_dt(1, 1, 15, 0), tenant="t2", user="u3", conversation="c4", is_user=False),
        _msg(_dt(2, 5, 0, 0), tenant="t2", user=None, conversation=None, is_user=False),
        _msg(END, user="u9", conversation="c9", is_user=True),
    ]
    users = [
        {"tenantId": "t1", "createdAt": _dt(1, 2)},
        {"tenantId": "t1", "createdAt": _dt(1, 23)},
        {"tenantId": "t1", "createdAt": _dt(2, 12)},
        {"tenantId": "t2", "createdAt": _dt(1, 0)},
        {"tenantId": "t2", "createdAt": _dt(2, 10)},
        # Outside window: excluded.
        {"tenantId": "t1", "createdAt": END},
        {"tenantId": "t1", "createdAt": START - (END - START)},
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 1),
            "messages": 3, "user_messages": 2, "assistant_messages": 1,
            "active_users": 2, "conversations": 2, "new_users": 2,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2),
            "messages": 1, "user_messages": 0, "assistant_messages": 1,
            "active_users": 1, "conversations": 1, "new_users": 1,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 1),
            "messages": 1, "user_messages": 0, "assistant_messages": 1,
            "active_users": 1, "conversations": 1, "new_users": 1,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 2),
            "messages": 1, "user_messages": 0, "assistant_messages": 1,
            "active_users": 0, "conversations": 0, "new_users": 1,
        },
    ]
    keys = ["tenant_id", "day"]
    with BeamTestPipeline() as p:
        msg_pcoll = p | "messages" >> beam.Create(messages)
        user_pcoll = p | "users" >> beam.Create(users)
        output = transforms.activity_daily(msg_pcoll, user_pcoll, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_messages_daily_retains_null_dimensions_and_null_tokens():
    messages = [
        _msg(_dt(1, 1), endpoint="openai", model="gpt-4", is_user=True, token_count=10),
        _msg(_dt(1, 2), endpoint="openai", model="gpt-4", is_user=True, token_count=None),
        _msg(_dt(1, 3), endpoint=None, model=None, is_user=False, token_count=7),
        _msg(_dt(2, 1), endpoint="openai", model=None, is_user=False, token_count=3),
        _msg(_dt(1, 4), tenant="t2", endpoint=None, model="claude", is_user=True, token_count=5),
        _msg(END, endpoint="openai", model="gpt-4", is_user=True, token_count=100),
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "endpoint": "openai",
            "model": "gpt-4", "is_created_by_user": True,
            "message_count": 2, "token_count": 10,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "endpoint": None,
            "model": None, "is_created_by_user": False,
            "message_count": 1, "token_count": 7,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2), "endpoint": "openai",
            "model": None, "is_created_by_user": False,
            "message_count": 1, "token_count": 3,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 1), "endpoint": None,
            "model": "claude", "is_created_by_user": True,
            "message_count": 1, "token_count": 5,
        },
    ]
    keys = ["tenant_id", "day", "endpoint", "model", "is_created_by_user"]
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.messages_daily(source, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_spend_daily_preserves_signs_and_converts_usd():
    transactions = [
        {
            "createdAt": _dt(1, 1), "tenantId": "t1", "model": "gpt-4",
            "context": "prompt", "tokenType": "prompt",
            "rawAmount": -100, "tokenValue": -500000,
            "inputTokens": 100, "writeTokens": None, "readTokens": 5,
        },
        {
            "createdAt": _dt(1, 2), "tenantId": "t1", "model": "gpt-4",
            "context": "prompt", "tokenType": "prompt",
            "rawAmount": -50, "tokenValue": -250000,
            "inputTokens": 50, "writeTokens": 0, "readTokens": None,
        },
        {
            "createdAt": _dt(1, 3), "tenantId": "t1", "model": None,
            "context": None, "tokenType": "credits",
            "rawAmount": 1000000, "tokenValue": 1000000,
            "inputTokens": None, "writeTokens": None, "readTokens": None,
        },
        {
            "createdAt": _dt(1, 4), "tenantId": "t2", "model": "claude",
            "context": "completion", "tokenType": "completion",
            "rawAmount": -10, "tokenValue": -25000,
            "inputTokens": 0, "writeTokens": 4, "readTokens": 2,
        },
        # Outside window.
        {
            "createdAt": END, "tenantId": "t1", "model": "gpt-4",
            "context": "prompt", "tokenType": "prompt",
            "rawAmount": -999, "tokenValue": -999999,
            "inputTokens": 999, "writeTokens": 999, "readTokens": 999,
        },
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "model": "gpt-4",
            "context": "prompt", "token_type": "prompt",
            "raw_amount_sum": -150.0, "token_value_sum": -750000.0,
            "spend_usd": -0.75, "input_tokens": 150, "write_tokens": 0,
            "read_tokens": 5,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "model": None,
            "context": None, "token_type": "credits",
            "raw_amount_sum": 1000000.0, "token_value_sum": 1000000.0,
            "spend_usd": 1.0, "input_tokens": 0, "write_tokens": 0,
            "read_tokens": 0,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 1), "model": "claude",
            "context": "completion", "token_type": "completion",
            "raw_amount_sum": -10.0, "token_value_sum": -25000.0,
            "spend_usd": -25000.0 * 1e-6, "input_tokens": 0, "write_tokens": 4,
            "read_tokens": 2,
        },
    ]
    keys = ["tenant_id", "day", "model", "context", "token_type"]
    with BeamTestPipeline() as p:
        source = p | "transactions" >> beam.Create(transactions)
        output = transforms.spend_daily(source, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_spend_daily_empty_transactions_produces_no_rows():
    with BeamTestPipeline() as p:
        source = p | "transactions" >> beam.Create([])
        output = transforms.spend_daily(source, start=START, end=END)
        assert_that(output, is_empty())


def test_agent_usage_daily_joins_conversations_and_retains_null_agent():
    messages = [
        _msg(_dt(1, 10), conversation="c1", user="u1"),
        _msg(_dt(1, 11), conversation="c1", user="u2", is_user=True),
        _msg(_dt(1, 12), conversation="c2", user="u1"),
        _msg(_dt(1, 13), conversation="c3", user="u3"),  # conversation has no agent
        _msg(_dt(1, 14), conversation="c_missing", user="u4"),  # missing conversation
        _msg(_dt(1, 15), conversation="c4", user="u6"),  # empty agent_id
        _msg(_dt(1, 16), conversation=None, user="u7"),  # no conversation id
        _msg(_dt(2, 9), conversation="c1", user="u1"),  # next day same agent
        _msg(_dt(1, 17), tenant="t2", conversation="c5", user="u5"),
        _msg(END, conversation="c1", user="u1"),  # outside window
    ]
    conversations = [
        {
            "conversationId": "c1", "tenantId": "t1", "agent_id": "agentA",
            "createdAt": _dt(1, 0), "updatedAt": _dt(1, 10), "isTemporary": False,
        },
        {
            "conversationId": "c2", "tenantId": "t1", "agent_id": "agentB",
            "createdAt": _dt(1, 0), "updatedAt": _dt(1, 12), "isTemporary": False,
        },
        {
            "conversationId": "c3", "tenantId": "t1", "agent_id": None,
            "createdAt": _dt(1, 0), "updatedAt": _dt(1, 13), "isTemporary": False,
        },
        {
            "conversationId": "c4", "tenantId": "t1", "agent_id": "",
            "createdAt": _dt(1, 0), "updatedAt": _dt(1, 15), "isTemporary": False,
        },
        {
            "conversationId": "c5", "tenantId": "t2", "agent_id": "agentX",
            "createdAt": _dt(1, 0), "updatedAt": _dt(1, 17), "isTemporary": False,
        },
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "agent_id": "agentA",
            "conversations": 1, "messages": 2, "active_users": 2,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "agent_id": "agentB",
            "conversations": 1, "messages": 1, "active_users": 1,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "agent_id": None,
            "conversations": 3, "messages": 4, "active_users": 4,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2), "agent_id": "agentA",
            "conversations": 1, "messages": 1, "active_users": 1,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 1), "agent_id": "agentX",
            "conversations": 1, "messages": 1, "active_users": 1,
        },
    ]
    keys = ["tenant_id", "day", "agent_id"]
    with BeamTestPipeline() as p:
        msg_pcoll = p | "messages" >> beam.Create(messages)
        conv_pcoll = p | "conversations" >> beam.Create(conversations)
        output = transforms.agent_usage_daily(
            msg_pcoll, conv_pcoll, start=START, end=END
        )
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_quality_daily_counts_assistant_outcomes_and_feedback():
    messages = [
        _msg(
            _dt(1, 1), endpoint="openai", model="gpt-4", is_user=False,
            error=True, unfinished=True, finish_reason="error",
            feedback={"rating": "thumbsDown", "tag": "wrong"},
        ),
        _msg(
            _dt(1, 2), endpoint="openai", model="gpt-4", is_user=False,
            error=False, unfinished=False, finish_reason="stop",
            feedback={"rating": "thumbsUp"},
        ),
        _msg(
            _dt(1, 3), endpoint="openai", model="gpt-4", is_user=False,
            finish_reason="stop",
        ),
        _msg(
            _dt(1, 4), endpoint="openai", model="gpt-4", is_user=False,
            finish_reason="length", feedback={"tag": "off_topic"},
        ),
        # User messages are excluded from quality metrics.
        _msg(
            _dt(1, 5), endpoint="openai", model="gpt-4", is_user=True,
            error=True, finish_reason="error", feedback={"rating": "thumbsDown"},
        ),
        # Missing dimensions retained.
        _msg(_dt(1, 6), endpoint=None, model=None, is_user=False),
        _msg(
            _dt(2, 1), tenant="t2", endpoint="anthropic", model="claude",
            is_user=False, finish_reason="stop",
        ),
        _msg(END, endpoint="openai", model="gpt-4", is_user=False, error=True),
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "endpoint": "openai",
            "model": "gpt-4", "responses": 4, "errors": 1, "unfinished": 1,
            "thumbs_up": 1, "thumbs_down": 1, "feedback_total": 3,
            "finish_reasons_json": json.dumps(
                {"error": 1, "length": 1, "stop": 2}, separators=(",", ":")
            ),
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 1), "endpoint": None,
            "model": None, "responses": 1, "errors": 0, "unfinished": 0,
            "thumbs_up": 0, "thumbs_down": 0, "feedback_total": 0,
            "finish_reasons_json": "{}",
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 2), "endpoint": "anthropic",
            "model": "claude", "responses": 1, "errors": 0, "unfinished": 0,
            "thumbs_up": 0, "thumbs_down": 0, "feedback_total": 0,
            "finish_reasons_json": '{"stop":1}',
        },
    ]
    keys = ["tenant_id", "day", "endpoint", "model"]
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.quality_daily(source, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_activity_hourly_empty_input_produces_no_rows():
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create([])
        output = transforms.activity_hourly(source, start=START, end=END)
        assert_that(output, is_empty())
