from __future__ import annotations

import pyarrow as pa

from librechat_capture import schemas

EXPECTED_COLUMNS = {
    "activity_hourly": [
        "tenant_id", "bucket_start_utc", "messages", "user_messages",
        "assistant_messages", "active_users", "conversations",
    ],
    "activity_daily": [
        "tenant_id", "day", "messages", "user_messages", "assistant_messages",
        "active_users", "conversations", "new_users",
    ],
    "messages_daily": [
        "tenant_id", "day", "endpoint", "model", "is_created_by_user",
        "message_count", "token_count",
    ],
    "spend_daily": [
        "tenant_id", "day", "model", "context", "token_type",
        "raw_amount_sum", "token_value_sum", "spend_usd",
        "input_tokens", "write_tokens", "read_tokens",
    ],
    "agent_usage_daily": [
        "tenant_id", "day", "agent_id", "conversations", "messages", "active_users",
    ],
    "quality_daily": [
        "tenant_id", "day", "endpoint", "model", "responses", "errors",
        "unfinished", "thumbs_up", "thumbs_down", "feedback_total",
        "finish_reasons_json",
    ],
    "item_usage_daily": [
        "tenant_id", "day", "kind", "item_id", "uses", "failed", "active_users",
    ],
    "tool_results_daily": [
        "tenant_id", "day", "tool_id", "calls", "active_users",
        "failed", "timeout", "empty", "unstarted", "exit",
    ],
    "tool_call_outcomes_daily": [
        "tenant_id", "day", "agent_id", "tool_id", "calls", "failed",
        "timeout", "empty", "unstarted", "exit", "auth", "denied", "rate",
        "network", "input", "busy", "space", "other", "rated", "cut_off",
        "nothing_relevant", "wrong_target",
    ],
    "usage_coverage": [
        "tenant_id", "since", "tools_since", "calls_since", "retention_days",
    ],
    "top_users": ["tenant_id", "user_key", "messages", "conversations"],
    "gone_quiet_users": ["tenant_id", "user_key", "last_message_at_utc"],
    "latest_conversations": [
        "tenant_id", "conversation_id", "user_key", "created_at_utc",
        "updated_at_utc", "last_message_at_utc", "message_count",
        "token_count", "is_temporary",
    ],
}


def test_all_tables_exist_with_designed_columns():
    assert set(schemas.TABLES) == set(EXPECTED_COLUMNS)
    assert schemas.TABLE_ORDER == tuple(EXPECTED_COLUMNS)
    for table_name, expected in EXPECTED_COLUMNS.items():
        schema = schemas.get_schema(table_name)
        assert schema.names == expected, table_name


def test_column_types_match_design():
    timestamp = pa.timestamp("us", tz="UTC")
    for table_name, schema in schemas.TABLES.items():
        for field in schema:
            if field.name == "tenant_id":
                assert pa.types.is_string(field.type)
            elif field.name in {"day"} and table_name not in {"usage_coverage"}:
                assert pa.types.is_date32(field.type), (table_name, field.name)
            elif field.name == "bucket_start_utc" or field.name.endswith("_at_utc") or (
                table_name == "usage_coverage" and field.name in {"since", "tools_since", "calls_since"}
            ):
                assert field.type == timestamp, (table_name, field.name)
            elif field.name in {"is_created_by_user", "is_temporary"}:
                assert pa.types.is_boolean(field.type), (table_name, field.name)
            elif field.name in {
                "raw_amount_sum", "token_value_sum", "spend_usd",
            }:
                assert pa.types.is_float64(field.type), (table_name, field.name)
            elif field.name in {"endpoint", "model", "context", "token_type", "agent_id",
                                "kind", "item_id", "tool_id", "user_key",
                                "conversation_id", "finish_reasons_json"}:
                assert pa.types.is_string(field.type), (table_name, field.name)
            else:
                assert pa.types.is_int64(field.type), (table_name, field.name)


def test_schemas_contain_no_forbidden_pii_or_text_fields():
    for table_name, schema in schemas.TABLES.items():
        names = set(schema.names)
        assert not (names & schemas.FORBIDDEN_COLUMN_NAMES), table_name
        # Raw user identifiers, emails, names, message text, tool IO never appear as columns.
        for field_name in names:
            assert field_name not in {"email", "name", "text", "content", "title", "actor", "user"}
            assert "email" not in field_name
            assert "password" not in field_name
            assert "tool_input" not in field_name
            assert "tool_output" not in field_name


def test_required_and_optional_table_sets():
    assert set(schemas.REQUIRED_TABLES) | set(schemas.OPTIONAL_TABLES) == set(schemas.TABLES)
    assert not set(schemas.REQUIRED_TABLES) & set(schemas.OPTIONAL_TABLES)
    assert set(schemas.OPTIONAL_TABLES) == {
        "item_usage_daily", "tool_results_daily", "tool_call_outcomes_daily", "usage_coverage",
    }
