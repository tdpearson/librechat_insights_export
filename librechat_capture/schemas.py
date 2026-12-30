"""Explicit PyArrow schemas and table definitions for the snapshot dataset."""

from __future__ import annotations

import pyarrow as pa

UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")
DAY_TYPE = pa.date32()


def _schema(fields: list[tuple[str, pa.DataType]]) -> pa.Schema:
    return pa.schema([pa.field(name, arrow_type, nullable=True) for name, arrow_type in fields])


TABLES: dict[str, pa.Schema] = {
    "activity_hourly": _schema([
        ("tenant_id", pa.string()),
        ("bucket_start_utc", UTC_TIMESTAMP),
        ("messages", pa.int64()),
        ("user_messages", pa.int64()),
        ("assistant_messages", pa.int64()),
        ("active_users", pa.int64()),
        ("conversations", pa.int64()),
    ]),
    "activity_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("messages", pa.int64()),
        ("user_messages", pa.int64()),
        ("assistant_messages", pa.int64()),
        ("active_users", pa.int64()),
        ("conversations", pa.int64()),
        ("new_users", pa.int64()),
    ]),
    "messages_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("endpoint", pa.string()),
        ("model", pa.string()),
        ("is_created_by_user", pa.bool_()),
        ("message_count", pa.int64()),
        ("token_count", pa.int64()),
    ]),
    "spend_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("model", pa.string()),
        ("context", pa.string()),
        ("token_type", pa.string()),
        ("raw_amount_sum", pa.float64()),
        ("token_value_sum", pa.float64()),
        ("spend_usd", pa.float64()),
        ("input_tokens", pa.int64()),
        ("write_tokens", pa.int64()),
        ("read_tokens", pa.int64()),
    ]),
    "agent_usage_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("agent_id", pa.string()),
        ("conversations", pa.int64()),
        ("messages", pa.int64()),
        ("active_users", pa.int64()),
    ]),
    "quality_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("endpoint", pa.string()),
        ("model", pa.string()),
        ("responses", pa.int64()),
        ("errors", pa.int64()),
        ("unfinished", pa.int64()),
        ("thumbs_up", pa.int64()),
        ("thumbs_down", pa.int64()),
        ("feedback_total", pa.int64()),
        ("finish_reasons_json", pa.string()),
    ]),
    "item_usage_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("kind", pa.string()),
        ("item_id", pa.string()),
        ("uses", pa.int64()),
        ("failed", pa.int64()),
        ("active_users", pa.int64()),
    ]),
    "tool_results_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("tool_id", pa.string()),
        ("calls", pa.int64()),
        ("active_users", pa.int64()),
        ("failed", pa.int64()),
        ("timeout", pa.int64()),
        ("empty", pa.int64()),
        ("unstarted", pa.int64()),
        ("exit", pa.int64()),
    ]),
    "tool_call_outcomes_daily": _schema([
        ("tenant_id", pa.string()),
        ("day", DAY_TYPE),
        ("agent_id", pa.string()),
        ("tool_id", pa.string()),
        ("calls", pa.int64()),
        ("failed", pa.int64()),
        ("timeout", pa.int64()),
        ("empty", pa.int64()),
        ("unstarted", pa.int64()),
        ("exit", pa.int64()),
        ("auth", pa.int64()),
        ("denied", pa.int64()),
        ("rate", pa.int64()),
        ("network", pa.int64()),
        ("input", pa.int64()),
        ("busy", pa.int64()),
        ("space", pa.int64()),
        ("other", pa.int64()),
        ("rated", pa.int64()),
        ("cut_off", pa.int64()),
        ("nothing_relevant", pa.int64()),
        ("wrong_target", pa.int64()),
    ]),
    "usage_coverage": _schema([
        ("tenant_id", pa.string()),
        ("since", UTC_TIMESTAMP),
        ("tools_since", UTC_TIMESTAMP),
        ("calls_since", UTC_TIMESTAMP),
        ("retention_days", pa.int64()),
    ]),
    "top_users": _schema([
        ("tenant_id", pa.string()),
        ("user_key", pa.string()),
        ("messages", pa.int64()),
        ("conversations", pa.int64()),
    ]),
    "gone_quiet_users": _schema([
        ("tenant_id", pa.string()),
        ("user_key", pa.string()),
        ("last_message_at_utc", UTC_TIMESTAMP),
    ]),
    "latest_conversations": _schema([
        ("tenant_id", pa.string()),
        ("conversation_id", pa.string()),
        ("user_key", pa.string()),
        ("created_at_utc", UTC_TIMESTAMP),
        ("updated_at_utc", UTC_TIMESTAMP),
        ("last_message_at_utc", UTC_TIMESTAMP),
        ("message_count", pa.int64()),
        ("token_count", pa.int64()),
        ("is_temporary", pa.bool_()),
    ]),
}

TABLE_ORDER: tuple[str, ...] = tuple(TABLES.keys())

REQUIRED_TABLES: tuple[str, ...] = (
    "activity_hourly",
    "activity_daily",
    "messages_daily",
    "spend_daily",
    "agent_usage_daily",
    "quality_daily",
    "top_users",
    "gone_quiet_users",
    "latest_conversations",
)

USAGE_STATS_TABLES: tuple[str, ...] = (
    "item_usage_daily",
    "tool_results_daily",
    "tool_call_outcomes_daily",
)

USAGE_COVERAGE_TABLE = "usage_coverage"

OPTIONAL_TABLES: tuple[str, ...] = (*USAGE_STATS_TABLES, USAGE_COVERAGE_TABLE)

# Fields that must never be exported as columns (raw identifiers, PII, or text).
FORBIDDEN_COLUMN_NAMES: frozenset[str] = frozenset({
    "text",
    "content",
    "title",
    "attachments",
    "files",
    "email",
    "name",
    "display_name",
    "username",
    "result",
    "actor",
    "user",
    "password",
    "metadata",
    "message_text",
    "tool_input",
    "tool_output",
})


def get_schema(table_name: str) -> pa.Schema:
    try:
        return TABLES[table_name]
    except KeyError as exc:
        raise KeyError(f"Unknown table: {table_name}") from exc


def column_names(table_name: str) -> list[str]:
    return list(get_schema(table_name).names)
