from __future__ import annotations

import json
from datetime import date, datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline

import apache_beam as beam

from librechat_capture import schemas, writer


def test_write_table_to_parquet_uses_schema_and_codec(tmp_path):
    run_paths = writer.prepare_run(tmp_path, "run-write")
    rows = [
        {
            "tenant_id": "t1",
            "bucket_start_utc": datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc),
            "messages": 3,
            "user_messages": 1,
            "assistant_messages": 2,
            "active_users": 2,
            "conversations": 2,
        }
    ]
    with BeamTestPipeline() as p:
        pcoll = p | "rows" >> beam.Create(rows)
        writer.write_table_to_parquet(
            pcoll, run_paths.staging, "activity_hourly", codec="zstd"
        )

    files = writer.parquet_files_for_table(run_paths.staging, "activity_hourly")
    assert len(files) == 1
    assert files[0].suffix == ".parquet"
    table = pq.read_table(str(files[0]))
    assert table.schema.equals(schemas.get_schema("activity_hourly"))
    assert table.to_pylist() == rows
    assert pq.ParquetFile(str(files[0])).metadata.row_group(0).column(0).compression == "ZSTD"
    assert writer.count_parquet_rows(run_paths.staging / "activity_hourly") == 1


def test_write_empty_table_produces_schemaful_zero_row_file(tmp_path):
    path = writer.write_empty_table(tmp_path, "spend_daily", codec="none")
    assert path.exists()
    table = pq.read_table(str(path))
    assert table.num_rows == 0
    assert table.schema.equals(schemas.get_schema("spend_daily"))
    assert writer.count_parquet_rows(path) == 0


def test_ensure_table_files_only_writes_non_skipped_missing_tables(tmp_path):
    writer.write_table_to_parquet  # keep import used
    paths = writer.prepare_run(tmp_path, "run-ensure")
    writer.write_empty_table(paths.staging, "messages_daily")
    writer.ensure_table_files(
        paths.staging,
        ["messages_daily", "activity_daily"],
        codec="snappy",
    )
    assert writer.parquet_files_for_table(paths.staging, "messages_daily")
    assert writer.count_parquet_rows(paths.staging / "activity_daily") == 0
    # Whether Beam emits no file or a zero-row file for an empty PCollection,
    # ensure_table_files leaves a schemaful zero-row table without overwriting data.
    with BeamTestPipeline() as p:
        empty = p | "empty" >> beam.Create([])
        writer.write_table_to_parquet(empty, paths.staging, "activity_hourly")
    writer.ensure_table_files(paths.staging, ["activity_hourly", "top_users"])
    assert writer.count_parquet_rows(paths.staging / "activity_hourly") == 0
    assert writer.count_parquet_rows(paths.staging / "top_users") == 0
    assert pq.read_table(str(writer.parquet_files_for_table(paths.staging, "activity_hourly")[0])).schema.equals(
        schemas.get_schema("activity_hourly")
    )
    assert not (paths.staging / "spend_daily").exists()


def test_prepare_run_refuses_existing_final_directory(tmp_path):
    existing = tmp_path / "dup"
    existing.mkdir()
    with pytest.raises(FileExistsError):
        writer.prepare_run(tmp_path, "dup")
    # No staging directory was left behind.
    assert not list(tmp_path.glob(".tmp-*"))


def test_publish_refuses_existing_final_and_keeps_staging(tmp_path):
    paths = writer.prepare_run(tmp_path, "run-pub")
    (paths.staging / "manifest.json").write_text("{}")
    (tmp_path / "run-pub").mkdir()
    with pytest.raises(FileExistsError):
        writer.publish_run(paths.staging, paths.final)
    assert paths.staging.exists()


def test_staged_run_cleans_up_on_failure(tmp_path):
    with pytest.raises(RuntimeError, match="boom"):
        with writer.staged_run(tmp_path, "failing") as paths:
            assert paths.staging.is_dir()
            assert not paths.final.exists()
            (paths.staging / "partial.parquet").write_bytes(b"partial")
            raise RuntimeError("boom")
    assert not paths.staging.exists()
    assert not paths.final.exists()
    assert not list(tmp_path.glob(".tmp-*"))


def test_manifest_from_parquet_metadata_and_skipped_tables(tmp_path):
    paths = writer.prepare_run(tmp_path, "manifest-run")
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    end = datetime(2026, 3, 2, tzinfo=timezone.utc)
    with BeamTestPipeline() as p:
        rows = [
            {
                "tenant_id": "t1", "day": date(2026, 1, 1),
                "endpoint": None, "model": "gpt", "is_created_by_user": True,
                "message_count": 2, "token_count": 10,
            },
            {
                "tenant_id": "t1", "day": date(2026, 1, 2),
                "endpoint": "openai", "model": "gpt", "is_created_by_user": False,
                "message_count": 1, "token_count": 5,
            },
        ]
        pcoll = p | "msgs" >> beam.Create(rows)
        writer.write_table_to_parquet(pcoll, paths.staging, "messages_daily")
    writer.ensure_table_files(paths.staging, ["activity_hourly"])
    skipped = {
        "item_usage_daily": "itemusages collection absent",
        "tool_results_daily": "itemusages collection absent",
        "tool_call_outcomes_daily": "itemusages collection absent",
        "usage_coverage": "usagecoverages collection absent",
    }
    manifest = writer.build_manifest(
        paths.staging,
        run_id="manifest-run",
        generated_at=datetime(2026, 3, 2, 1, 2, 3, tzinfo=timezone.utc),
        start=start,
        end=end,
        database="librechat",
        collections_read=["messages"],
        optional_collections_present={"itemusages": False, "usagecoverages": False},
        skipped_tables=skipped,
        notes=["Usage stats unavailable"],
    )
    writer.write_manifest(paths.staging, manifest)
    stored_text = (paths.staging / "manifest.json").read_text()
    stored = json.loads(stored_text)
    assert stored == manifest

    assert stored["schema_version"] == "1.0"
    assert stored["hash_algorithm"] == "HMAC-SHA256"
    assert stored["run_id"] == "manifest-run"
    assert stored["generated_at"] == "2026-03-02T01:02:03Z"
    assert stored["window"] == {
        "start": "2026-01-01T00:00:00Z",
        "end": "2026-03-02T00:00:00Z",
    }
    assert stored["source"] == {
        "database": "librechat",
        "collections_read": ["messages"],
        "optional_collections_present": {"itemusages": False, "usagecoverages": False},
    }
    assert stored["notes"] == ["Usage stats unavailable"]
    by_name = {entry["name"]: entry for entry in stored["tables"]}
    assert list(by_name) == list(schemas.TABLE_ORDER)
    assert by_name["messages_daily"] == {
        "name": "messages_daily", "row_count": 2, "skipped": False, "reason": None,
    }
    assert by_name["activity_hourly"]["row_count"] == 0
    assert by_name["activity_hourly"]["skipped"] is False
    for name, reason in skipped.items():
        assert by_name[name] == {
            "name": name, "row_count": 0, "skipped": True, "reason": reason,
        }
    assert "secret" not in stored_text.lower()
    assert "mongodb://" not in stored_text
    assert "mongodb+srv://" not in stored_text


def test_manifest_accepts_list_of_optional_collections(tmp_path):
    paths = writer.prepare_run(tmp_path, "manifest-list")
    manifest = writer.build_manifest(
        paths.staging,
        run_id="manifest-list",
        generated_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        start=datetime(2026, 1, 1, tzinfo=timezone.utc),
        end=datetime(2026, 1, 2, tzinfo=timezone.utc),
        database="db",
        collections_read=[],
        optional_collections_present=["itemusages"],
        skipped_tables={},
        notes=[],
        tables=["top_users"],
    )
    assert manifest["source"]["optional_collections_present"] == ["itemusages"]
    assert manifest["tables"] == [
        {"name": "top_users", "row_count": 0, "skipped": False, "reason": None}
    ]
