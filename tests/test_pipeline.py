from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone

import pyarrow.parquet as pq
import pytest
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline

from librechat_capture import hashing, pipeline, schemas, writer
from librechat_capture.config import CaptureConfig, ConfigError

UTC = timezone.utc
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 3, 1, tzinfo=UTC)
NOW = datetime(2026, 3, 2, 12, 0, tzinfo=UTC)

SECRET = "HASH_SECRET_VALUE_123"
URI_PASSWORD = "super-secret-password"
MONGO_URI = f"mongodb://reader:{URI_PASSWORD}@db.example.com:27017/librechat?authSource=admin"
PRIVATE_TEXT = "TOP_SECRET_MESSAGE_TEXT"
PRIVATE_CONTENT = "TOP_SECRET_CONTENT_JSON"
PRIVATE_TITLE = "TOP_SECRET_CONVERSATION_TITLE"
PRIVATE_EMAIL = "alice@secret-example.com"
PRIVATE_NAME = "Alice Secret Name"
ACTOR_HASH = "LIBRECHAT_ACTOR_HASH_XYZ"
RAW_USERS = ("raw-user-1", "raw-user-2", "raw-user-3", "raw-recent")


def make_config(tmp_path, *, run_id="run-1", **overrides) -> CaptureConfig:
    base = dict(
        mongo_uri=MONGO_URI,
        mongo_db="librechat",
        start=START,
        end=END,
        output_dir=str(tmp_path),
        run_id=run_id,
        hash_secret=SECRET,
        tenant_id=None,
        mongo_bucket_auto=False,
        parquet_codec="snappy",
        latest_conversations_limit=3,
        client_params={},
    )
    base.update(overrides)
    return CaptureConfig(**base)


def _test_pipeline_factory(options):
    return BeamTestPipeline(options=options)


def base_records(*, include_usage: bool = False) -> dict[str, list[dict]]:
    messages = [
        {
            "createdAt": datetime(2026, 1, 2, 10, 15, tzinfo=UTC),
            "tenantId": "t1", "user": "raw-user-1", "conversationId": "c1",
            "isCreatedByUser": True, "tokenCount": 10, "endpoint": "openai",
            "model": "gpt-4", "error": None, "unfinished": None,
            "finish_reason": None, "feedback": None,
            "text": PRIVATE_TEXT, "content": PRIVATE_CONTENT,
            "attachments": [PRIVATE_CONTENT], "metadata": {"secret": PRIVATE_TEXT},
            "name": PRIVATE_NAME, "email": PRIVATE_EMAIL,
        },
        {
            "createdAt": datetime(2026, 1, 2, 10, 20, tzinfo=UTC),
            "tenantId": "t1", "user": "raw-user-1", "conversationId": "c1",
            "isCreatedByUser": False, "tokenCount": 20, "endpoint": "openai",
            "model": "gpt-4", "error": False, "unfinished": False,
            "finish_reason": "stop", "feedback": {"rating": "thumbsUp"},
            "text": PRIVATE_TEXT,
        },
        {
            "createdAt": datetime(2026, 1, 2, 11, 0, tzinfo=UTC),
            "tenantId": "t1", "user": "raw-user-2", "conversationId": "c2",
            "isCreatedByUser": False, "tokenCount": 5, "endpoint": "openai",
            "model": "gpt-4", "error": True, "unfinished": True,
            "finish_reason": "error", "feedback": {"rating": "thumbsDown"},
        },
        {
            "createdAt": datetime(2026, 1, 3, 9, 0, tzinfo=UTC),
            "tenantId": "t2", "user": "raw-user-3", "conversationId": "c3",
            "isCreatedByUser": True, "tokenCount": None, "endpoint": None,
            "model": None, "error": None, "unfinished": None,
            "finish_reason": None, "feedback": None,
        },
        {
            "createdAt": datetime(2026, 1, 4, 12, 0, tzinfo=UTC),
            "tenantId": "t1", "user": "raw-user-2",
            "conversationId": "c_missing", "isCreatedByUser": False,
            "tokenCount": 1, "endpoint": "openai", "model": "gpt-4",
            "error": False, "unfinished": False, "finish_reason": "stop",
            "feedback": None,
        },
        {
            "createdAt": datetime(2026, 1, 5, 9, 0, tzinfo=UTC),
            "tenantId": "t1", "user": "raw-user-1", "conversationId": "c1",
            "isCreatedByUser": False, "tokenCount": 2, "endpoint": "openai",
            "model": "gpt-4", "error": False, "unfinished": False,
            "finish_reason": "stop", "feedback": {"rating": "thumbsUp"},
        },
        {
            "createdAt": datetime(2026, 2, 20, 8, 0, tzinfo=UTC),
            "tenantId": "t1", "user": "raw-recent", "conversationId": "c2",
            "isCreatedByUser": True, "tokenCount": 3, "endpoint": "openai",
            "model": "gpt-4", "error": None, "unfinished": None,
            "finish_reason": None, "feedback": None,
        },
        # Outside the window.
        {
            "createdAt": END,
            "tenantId": "t1", "user": "raw-user-1", "conversationId": "c1",
            "isCreatedByUser": False, "tokenCount": 99, "endpoint": "openai",
            "model": "gpt-4", "error": True, "finish_reason": "error",
            "feedback": {"rating": "thumbsDown"}, "text": PRIVATE_TEXT,
        },
    ]
    conversations = [
        {
            "conversationId": "c1", "tenantId": "t1", "agent_id": "agentA",
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 5, tzinfo=UTC),
            "isTemporary": False, "title": PRIVATE_TITLE,
        },
        {
            "conversationId": "c2", "tenantId": "t1", "agent_id": "agentB",
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 2, 20, tzinfo=UTC),
            "isTemporary": True, "title": PRIVATE_TITLE,
        },
        {
            "conversationId": "c3", "tenantId": "t2", "agent_id": None,
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 3, tzinfo=UTC),
            "isTemporary": False, "title": PRIVATE_TITLE,
        },
        {
            "conversationId": "c_no_messages", "tenantId": "t1", "agent_id": "agentC",
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 1, tzinfo=UTC),
            "isTemporary": False, "title": PRIVATE_TITLE,
        },
    ]
    users = [
        {
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC), "tenantId": "t1",
            "name": PRIVATE_NAME, "email": PRIVATE_EMAIL,
        },
        {
            "createdAt": datetime(2026, 1, 3, tzinfo=UTC), "tenantId": "t2",
            "name": PRIVATE_NAME, "email": PRIVATE_EMAIL,
        },
    ]
    transactions = [
        {
            "createdAt": datetime(2026, 1, 2, tzinfo=UTC), "tenantId": "t1",
            "model": "gpt-4", "context": "prompt", "tokenType": "prompt",
            "rawAmount": -100, "tokenValue": -500000, "inputTokens": 100,
            "writeTokens": 5, "readTokens": 2, "user": "raw-user-1",
        },
        {
            "createdAt": datetime(2026, 1, 3, tzinfo=UTC), "tenantId": "t2",
            "model": None, "context": None, "tokenType": "credits",
            "rawAmount": 1000000, "tokenValue": 1000000, "inputTokens": None,
            "writeTokens": None, "readTokens": None, "user": "raw-user-3",
        },
    ]
    records: dict[str, list[dict]] = {
        "messages": messages,
        "conversations": conversations,
        "users": users,
        "transactions": transactions,
    }
    if include_usage:
        records["itemusages"] = [
            {
                "day": datetime(2026, 1, 2, tzinfo=UTC), "tenantId": "t1",
                "kind": "prompt", "itemId": "p1", "actor": ACTOR_HASH,
                "uses": 2, "failed": 0,
            },
            {
                "day": datetime(2026, 1, 2, tzinfo=UTC), "tenantId": "t2",
                "kind": "prompt", "itemId": "p1", "actor": "ACTOR_HASH_2",
                "uses": 1, "failed": 0,
            },
            {
                "day": datetime(2026, 1, 2, tzinfo=UTC), "tenantId": "t1",
                "kind": "tool", "itemId": "toolX", "actor": ACTOR_HASH,
                "uses": 3, "failed": 1, "timeout": 1, "empty": 0,
                "unstarted": 0, "exit": 1,
            },
            {
                "day": datetime(2026, 1, 2, tzinfo=UTC), "tenantId": "t1",
                "kind": "call", "itemId": "agentA/toolX", "actor": "",
                "uses": 2, "failed": 1, "timeout": 0, "empty": 0,
                "unstarted": 0, "exit": 0, "auth": 1, "denied": 0, "rate": 0,
                "network": 0, "input": 0, "busy": 0, "space": 0, "other": 0,
                "rated": 0, "cut_off": 0, "nothing_relevant": 0, "wrong_target": 0,
            },
            {
                "day": datetime(2026, 1, 2, tzinfo=UTC), "tenantId": "t1",
                "kind": "call", "itemId": "/toolY", "actor": "",
                "uses": 1,
            },
            # Outside window on the day field.
            {
                "day": END, "tenantId": "t1", "kind": "prompt",
                "itemId": "p1", "actor": ACTOR_HASH, "uses": 99,
            },
        ]
        records["usagecoverages"] = [
            {
                "tenantId": "t1",
                "since": datetime(2025, 12, 1, tzinfo=UTC),
                "tools": datetime(2025, 12, 2, tzinfo=UTC),
                "calls": datetime(2025, 12, 3, tzinfo=UTC),
                "retentionDays": 30,
            },
        ]
    return records


def _read_table(final_dir, table_name):
    files = writer.parquet_files_for_table(final_dir, table_name)
    assert files, f"missing parquet files for {table_name}"
    first_schema = pq.read_table(str(files[0])).schema
    for extra in files[1:]:
        assert pq.read_table(str(extra)).schema.equals(first_schema)
    assert first_schema.equals(schemas.get_schema(table_name))
    return pq.read_table([str(path) for path in files])


def _assert_manifest_and_privacy(final_dir, manifest, manifest_text, *, expected_skipped):
    assert manifest["schema_version"] == "1.0"
    assert manifest["hash_algorithm"] == "HMAC-SHA256"
    assert manifest["generated_at"] == "2026-03-02T12:00:00Z"
    assert manifest["window"] == {
        "start": "2026-01-01T00:00:00Z", "end": "2026-03-01T00:00:00Z",
    }
    assert manifest["source"]["database"] == "librechat"

    entries = manifest["tables"]
    assert [entry["name"] for entry in entries] == list(schemas.TABLE_ORDER)
    forbidden_markers = [
        PRIVATE_TEXT, PRIVATE_CONTENT, PRIVATE_TITLE, PRIVATE_EMAIL,
        PRIVATE_NAME, ACTOR_HASH, SECRET, URI_PASSWORD, MONGO_URI,
        *RAW_USERS,
    ]
    for entry in entries:
        name = entry["name"]
        table_dir = final_dir / name
        if name in expected_skipped:
            assert entry == {
                "name": name,
                "row_count": 0,
                "skipped": True,
                "reason": expected_skipped[name],
            }
            assert not table_dir.exists()
            continue
        assert entry["skipped"] is False
        assert entry["reason"] is None
        files = writer.parquet_files_for_table(final_dir, name)
        assert files, name
        row_count = writer.count_parquet_rows(table_dir)
        assert entry["row_count"] == row_count
        table = _read_table(final_dir, name)
        assert table.num_rows == row_count
        assert not (set(table.schema.names) & schemas.FORBIDDEN_COLUMN_NAMES)
        serialized_rows = json.dumps(table.to_pylist(), default=str)
        for marker in forbidden_markers:
            assert marker not in serialized_rows, (name, marker)

    for marker in forbidden_markers:
        assert marker not in manifest_text, marker


def _assert_no_temp_dirs(output_dir):
    assert not list(output_dir.glob(".tmp-*"))


def test_run_capture_end_to_end_required_tables_and_usage_stats_skipped(tmp_path):
    config = make_config(tmp_path, run_id="run-required")
    records = base_records(include_usage=False)
    result = pipeline.run_capture(
        config,
        pipeline_options=PipelineOptions([]),
        synthetic_records=records,
        pipeline_factory=_test_pipeline_factory,
        now=NOW,
    )
    final_dir = tmp_path / "run-required"
    assert result == str(final_dir)
    assert final_dir.is_dir()
    _assert_no_temp_dirs(tmp_path)

    manifest_text = (final_dir / "manifest.json").read_text()
    manifest = json.loads(manifest_text)
    expected_skipped = {
        "item_usage_daily": "itemusages collection absent",
        "tool_results_daily": "itemusages collection absent",
        "tool_call_outcomes_daily": "itemusages collection absent",
        "usage_coverage": "usagecoverages collection absent",
    }
    _assert_manifest_and_privacy(
        final_dir, manifest, manifest_text, expected_skipped=expected_skipped
    )
    assert manifest["source"]["optional_collections_present"] == {
        "itemusages": False, "usagecoverages": False,
    }
    assert manifest["source"]["collections_read"] == [
        "messages", "conversations", "users", "transactions",
    ]
    entry_by_name = {entry["name"]: entry for entry in manifest["tables"]}
    for required in schemas.REQUIRED_TABLES:
        assert entry_by_name[required]["row_count"] > 0, required
    notes = "\n".join(manifest["notes"])
    assert "Usage stats unavailable" in notes
    assert "Usage coverage unavailable" in notes
    assert "spend data was unavailable" not in notes

    # Spot-check hashed keys and no raw user identifiers.
    top_users = _read_table(final_dir, "top_users").to_pylist()
    keys = {row["user_key"] for row in top_users}
    assert hashing.user_key(SECRET, "raw-user-1") in keys
    assert hashing.user_key(SECRET, "raw-user-2") in keys
    latest = _read_table(final_dir, "latest_conversations").to_pylist()
    assert len(latest) == 4  # 3 for t1 (limit 3) + 1 for t2
    missing_meta = [row for row in latest if row["conversation_id"] == "c_missing"]
    assert len(missing_meta) == 1
    assert missing_meta[0]["created_at_utc"] is None
    assert missing_meta[0]["is_temporary"] is None
    assert missing_meta[0]["last_message_at_utc"] == datetime(2026, 1, 4, 12, tzinfo=UTC)
    gone_quiet = _read_table(final_dir, "gone_quiet_users").to_pylist()
    quiet_keys = {row["user_key"] for row in gone_quiet}
    assert hashing.user_key(SECRET, "raw-user-2") in quiet_keys
    assert hashing.user_key(SECRET, "raw-recent") not in quiet_keys


def test_run_capture_end_to_end_with_usage_stats_present(tmp_path):
    config = make_config(tmp_path, run_id="run-usage", parquet_codec="none")
    records = base_records(include_usage=True)
    result = pipeline.run_capture(
        config,
        pipeline_options=PipelineOptions([]),
        synthetic_records=records,
        pipeline_factory=_test_pipeline_factory,
        now=NOW,
    )
    final_dir = tmp_path / "run-usage"
    assert result == str(final_dir)
    _assert_no_temp_dirs(tmp_path)

    manifest_text = (final_dir / "manifest.json").read_text()
    manifest = json.loads(manifest_text)
    _assert_manifest_and_privacy(
        final_dir, manifest, manifest_text, expected_skipped={}
    )
    assert manifest["source"]["optional_collections_present"] == {
        "itemusages": True, "usagecoverages": True,
    }
    assert manifest["source"]["collections_read"] == [
        "messages", "conversations", "users", "transactions",
        "itemusages", "usagecoverages",
    ]
    assert not any("Usage stats unavailable" in note for note in manifest["notes"])
    assert not any("Usage coverage unavailable" in note for note in manifest["notes"])

    entry_by_name = {entry["name"]: entry for entry in manifest["tables"]}
    for name in schemas.TABLE_ORDER:
        assert entry_by_name[name]["skipped"] is False
        assert entry_by_name[name]["row_count"] > 0, name

    item_usage = _read_table(final_dir, "item_usage_daily").to_pylist()
    assert {row["tenant_id"] for row in item_usage} == {"t1", "t2"}
    tool_results = _read_table(final_dir, "tool_results_daily").to_pylist()
    assert len(tool_results) == 1
    assert tool_results[0]["calls"] == 3
    assert tool_results[0]["active_users"] == 1
    assert tool_results[0]["failed"] == 1
    assert tool_results[0]["timeout"] == 1
    assert tool_results[0]["exit"] == 1
    outcomes = _read_table(final_dir, "tool_call_outcomes_daily").to_pylist()
    by_agent = {row["agent_id"]: row for row in outcomes}
    assert by_agent["agentA"]["tool_id"] == "toolX"
    assert by_agent["agentA"]["calls"] == 2
    assert by_agent["agentA"]["auth"] == 1
    assert by_agent[None]["tool_id"] == "toolY"
    assert by_agent[None]["calls"] == 1
    coverage = _read_table(final_dir, "usage_coverage").to_pylist()
    assert coverage == [{
        "tenant_id": "t1",
        "since": datetime(2025, 12, 1, tzinfo=UTC),
        "tools_since": datetime(2025, 12, 2, tzinfo=UTC),
        "calls_since": datetime(2025, 12, 3, tzinfo=UTC),
        "retention_days": 30,
    }]

    # With codec none, verify raw Parquet bytes also contain no forbidden markers.
    forbidden_markers = [
        PRIVATE_TEXT, PRIVATE_CONTENT, PRIVATE_TITLE, PRIVATE_EMAIL,
        PRIVATE_NAME, ACTOR_HASH, "ACTOR_HASH_2", SECRET, URI_PASSWORD,
        *RAW_USERS,
    ]
    for path in final_dir.rglob("*.parquet"):
        raw = path.read_bytes()
        for marker in forbidden_markers:
            assert marker.encode("utf-8") not in raw, (path.name, marker)


def test_run_capture_empty_transactions_notes_spend_unavailable(tmp_path):
    config = make_config(tmp_path, run_id="run-no-spend")
    records = base_records(include_usage=False)
    records["transactions"] = []
    result = pipeline.run_capture(
        config,
        pipeline_options=PipelineOptions([]),
        synthetic_records=records,
        pipeline_factory=_test_pipeline_factory,
        now=NOW,
    )
    final_dir = tmp_path / "run-no-spend"
    manifest = json.loads((final_dir / "manifest.json").read_text())
    _assert_manifest_and_privacy(
        final_dir,
        manifest,
        (final_dir / "manifest.json").read_text(),
        expected_skipped={
            "item_usage_daily": "itemusages collection absent",
            "tool_results_daily": "itemusages collection absent",
            "tool_call_outcomes_daily": "itemusages collection absent",
            "usage_coverage": "usagecoverages collection absent",
        },
    )
    assert "transactions" not in manifest["source"]["collections_read"]
    entry = {e["name"]: e for e in manifest["tables"]}["spend_daily"]
    assert entry == {
        "name": "spend_daily", "row_count": 0, "skipped": False, "reason": None,
    }
    table = _read_table(final_dir, "spend_daily")
    assert table.num_rows == 0
    assert any(
        "spend data was unavailable" in note for note in manifest["notes"]
    )


def test_run_capture_forced_failure_publishes_nothing_and_cleans_staging(
    tmp_path, monkeypatch
):
    def fail_ensure(*args, **kwargs):
        raise RuntimeError("forced failure after pipeline run")

    monkeypatch.setattr(writer, "ensure_table_files", fail_ensure)
    config = make_config(tmp_path, run_id="run-fail")
    with pytest.raises(RuntimeError, match="forced failure"):
        pipeline.run_capture(
            config,
            pipeline_options=PipelineOptions([]),
            synthetic_records=base_records(include_usage=False),
            pipeline_factory=_test_pipeline_factory,
            now=NOW,
        )
    assert not (tmp_path / "run-fail").exists()
    _assert_no_temp_dirs(tmp_path)
    # No manifest was published anywhere.
    assert not list(tmp_path.rglob("manifest.json"))


def test_run_capture_rejects_missing_secret_before_connecting(tmp_path, monkeypatch):
    def fail_client(*args, **kwargs):
        raise AssertionError("MongoClient must not be created without a secret")

    monkeypatch.setattr(pipeline.sources.pymongo, "MongoClient", fail_client)
    output_dir = tmp_path / "never-created"
    config = make_config(output_dir, run_id="no-secret", hash_secret="")
    with pytest.raises(ConfigError, match="hash_secret"):
        pipeline.run_capture(config)
    assert not output_dir.exists()


def test_run_capture_refuses_to_overwrite_existing_run(tmp_path):
    existing = tmp_path / "run-existing"
    existing.mkdir()
    sentinel = existing / "keep.txt"
    sentinel.write_text("keep me")
    config = make_config(tmp_path, run_id="run-existing")
    with pytest.raises(FileExistsError, match="already exists"):
        pipeline.run_capture(
            config,
            pipeline_options=PipelineOptions([]),
            synthetic_records=base_records(include_usage=False),
            pipeline_factory=_test_pipeline_factory,
            now=NOW,
        )
    assert sentinel.read_text() == "keep me"
    _assert_no_temp_dirs(tmp_path)


def test_run_capture_does_not_log_secret_credentials_or_pii(tmp_path, caplog):
    config = make_config(tmp_path, run_id="run-logs")
    logger = logging.getLogger("test_pipeline_logging")
    with caplog.at_level(logging.INFO, logger="test_pipeline_logging"):
        pipeline.run_capture(
            config,
            synthetic_records=base_records(include_usage=False),
            pipeline_factory=_test_pipeline_factory,
            now=NOW,
            logger=logger,
        )
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "run-logs" in logged
    for marker in [SECRET, URI_PASSWORD, MONGO_URI, PRIVATE_TEXT, PRIVATE_EMAIL,
                   PRIVATE_NAME, ACTOR_HASH, *RAW_USERS]:
        assert marker not in logged, marker
