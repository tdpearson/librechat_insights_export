from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow.parquet as pq
import pytest

from librechat_capture import hashing, schemas, writer

TEST_MONGO_URI = os.environ.get("LIBRECHAT_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(
    not TEST_MONGO_URI,
    reason="LIBRECHAT_TEST_MONGO_URI is not set; skipping MongoDB integration test",
)

REPO_ROOT = Path(__file__).resolve().parent.parent
UTC = timezone.utc
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 3, 1, tzinfo=UTC)
SECRET = "integration-hash-secret"
PRIVATE_TEXT = "IT_PRIVATE_MESSAGE_TEXT"
PRIVATE_CONTENT = "IT_PRIVATE_CONTENT"
PRIVATE_TITLE = "IT_PRIVATE_TITLE"
PRIVATE_EMAIL = "it-private@example.com"
PRIVATE_NAME = "IT Private Name"
RAW_USER = "it-raw-user-1"
ACTOR_HASH = "IT_ACTOR_HASH_VALUE"


def _run_cli(args: list[str]) -> subprocess.CompletedProcess:
    env = {key: value for key, value in os.environ.items() if not key.startswith("LIBRECHAT_")}
    return subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), *args],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )


def _seed_database(db):
    import bson

    user_oid = bson.ObjectId()
    db["messages"].insert_many([
        {
            "messageId": "m1",
            "conversationId": "c1",
            "user": RAW_USER,
            "createdAt": datetime(2026, 1, 2, 10, 15, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 2, 10, 15, tzinfo=UTC),
            "tenantId": "t1",
            "isCreatedByUser": True,
            "tokenCount": 10,
            "endpoint": "openai",
            "model": "gpt-4",
            "text": PRIVATE_TEXT,
            "content": [{"type": "text", "text": PRIVATE_CONTENT}],
            "attachments": [{"name": "secret-attachment"}],
        },
        {
            "messageId": "m2",
            "conversationId": "c1",
            "user": RAW_USER,
            "createdAt": datetime(2026, 1, 2, 10, 16, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 2, 10, 16, tzinfo=UTC),
            "tenantId": "t1",
            "isCreatedByUser": False,
            "tokenCount": 20,
            "endpoint": "openai",
            "model": "gpt-4",
            "error": False,
            "unfinished": False,
            "finish_reason": "stop",
            "feedback": {"rating": "thumbsUp"},
            "text": PRIVATE_TEXT,
        },
    ])
    db["conversations"].insert_one({
        "conversationId": "c1",
        "user": RAW_USER,
        "tenantId": "t1",
        "agent_id": "agentA",
        "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
        "updatedAt": datetime(2026, 1, 2, 10, 16, tzinfo=UTC),
        "isTemporary": False,
        "title": PRIVATE_TITLE,
        "messages": ["m1", "m2"],
    })
    db["users"].insert_one({
        "_id": user_oid,
        "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
        "tenantId": "t1",
        "name": PRIVATE_NAME,
        "email": PRIVATE_EMAIL,
        "password": "hashed-password-value",
    })
    db["transactions"].insert_one({
        "user": user_oid,
        "conversationId": "c1",
        "tokenType": "prompt",
        "model": "gpt-4",
        "context": "prompt",
        "rawAmount": -100,
        "tokenValue": -500000,
        "inputTokens": 100,
        "writeTokens": 5,
        "readTokens": 2,
        "createdAt": datetime(2026, 1, 2, 10, 16, tzinfo=UTC),
        "tenantId": "t1",
    })
    db["itemusages"].insert_many([
        {
            "tenantId": "t1",
            "kind": "prompt",
            "itemId": "prompt-1",
            "day": datetime(2026, 1, 2, tzinfo=UTC),
            "actor": ACTOR_HASH,
            "uses": 2,
            "failed": 0,
            "lastUsed": datetime(2026, 1, 2, tzinfo=UTC),
        },
        {
            "tenantId": "t1",
            "kind": "tool",
            "itemId": "toolX",
            "day": datetime(2026, 1, 2, tzinfo=UTC),
            "actor": ACTOR_HASH,
            "uses": 3,
            "failed": 1,
            "timeout": 1,
            "exit": 1,
            "lastUsed": datetime(2026, 1, 2, tzinfo=UTC),
        },
        {
            "tenantId": "t1",
            "kind": "call",
            "itemId": "agentA/toolX",
            "day": datetime(2026, 1, 2, tzinfo=UTC),
            "actor": "",
            "uses": 2,
            "failed": 1,
            "auth": 1,
            "lastUsed": datetime(2026, 1, 2, tzinfo=UTC),
        },
    ])
    db["usagecoverages"].insert_one({
        "tenantId": "t1",
        "since": datetime(2025, 12, 1, tzinfo=UTC),
        "tools": datetime(2025, 12, 2, tzinfo=UTC),
        "calls": datetime(2025, 12, 3, tzinfo=UTC),
        "retentionDays": 30,
    })


def test_cli_end_to_end_against_mongodb(tmp_path):
    import pymongo

    client = pymongo.MongoClient(TEST_MONGO_URI, serverSelectionTimeoutMS=10000)
    db_name = f"librechat_capture_it_{uuid.uuid4().hex[:12]}"
    db = client[db_name]
    try:
        _seed_database(db)
        args = [
            "--mongo_uri", TEST_MONGO_URI,
            "--mongo_db", db_name,
            "--output_dir", str(tmp_path),
            "--run_id", "integration-run",
            "--hash_secret", SECRET,
            "--start", "2026-01-01T00:00:00Z",
            "--end", "2026-03-01T00:00:00Z",
            "--parquet_codec", "none",
            "--runner=DirectRunner",
        ]
        completed = _run_cli(args)
        assert completed.returncode == 0, completed.stderr + completed.stdout
        combined_output = completed.stdout + "\n" + completed.stderr
        for marker in [SECRET, PRIVATE_TEXT, PRIVATE_EMAIL, PRIVATE_NAME, ACTOR_HASH, RAW_USER]:
            assert marker not in combined_output
        parsed_uri = urlsplit(TEST_MONGO_URI)
        if parsed_uri.password:
            assert parsed_uri.password not in combined_output
        if parsed_uri.username:
            assert parsed_uri.username not in combined_output

        final_dir = tmp_path / "integration-run"
        manifest_text = (final_dir / "manifest.json").read_text()
        manifest = json.loads(manifest_text)
        assert manifest["schema_version"] == "1.0"
        assert manifest["hash_algorithm"] == "HMAC-SHA256"
        assert manifest["window"] == {
            "start": "2026-01-01T00:00:00Z", "end": "2026-03-01T00:00:00Z",
        }
        assert manifest["source"]["database"] == db_name
        entries = {entry["name"]: entry for entry in manifest["tables"]}
        assert list(entries) == list(schemas.TABLE_ORDER)
        for name in schemas.TABLE_ORDER:
            entry = entries[name]
            assert entry["skipped"] is False
            assert entry["row_count"] > 0, name
            files = writer.parquet_files_for_table(final_dir, name)
            assert files, name
            assert writer.count_parquet_rows(final_dir / name) == entry["row_count"]
            table = pq.read_table([str(path) for path in files])
            assert table.num_rows == entry["row_count"]
            assert table.schema.equals(schemas.get_schema(name))
            assert not (set(table.schema.names) & schemas.FORBIDDEN_COLUMN_NAMES)
            serialized = json.dumps(table.to_pylist(), default=str)
            for marker in [
                PRIVATE_TEXT, PRIVATE_CONTENT, PRIVATE_TITLE, PRIVATE_EMAIL,
                PRIVATE_NAME, ACTOR_HASH, RAW_USER, SECRET, "hashed-password-value",
                TEST_MONGO_URI,
            ]:
                assert marker not in serialized, (name, marker)

        for marker in [
            PRIVATE_TEXT, PRIVATE_CONTENT, PRIVATE_TITLE, PRIVATE_EMAIL,
            PRIVATE_NAME, ACTOR_HASH, RAW_USER, SECRET, TEST_MONGO_URI,
            "hashed-password-value",
        ]:
            assert marker not in manifest_text
            for path in final_dir.rglob("*.parquet"):
                assert marker.encode("utf-8") not in path.read_bytes(), (path.name, marker)

        top_users = pq.read_table(
            [str(path) for path in writer.parquet_files_for_table(final_dir, "top_users")]
        ).to_pylist()
        assert {row["user_key"] for row in top_users} == {hashing.user_key(SECRET, RAW_USER)}

        # Removing optional collections produces a run with skipped usage tables.
        db.drop_collection("itemusages")
        db.drop_collection("usagecoverages")
        args[args.index("integration-run")] = "integration-run-skipped"
        completed_skipped = _run_cli(args)
        assert completed_skipped.returncode == 0, completed_skipped.stderr + completed_skipped.stdout
        skipped_dir = tmp_path / "integration-run-skipped"
        skipped_manifest = json.loads((skipped_dir / "manifest.json").read_text())
        skipped_entries = {entry["name"]: entry for entry in skipped_manifest["tables"]}
        for table_name in schemas.OPTIONAL_TABLES:
            assert skipped_entries[table_name]["skipped"] is True
            assert skipped_entries[table_name]["row_count"] == 0
            assert not (skipped_dir / table_name).exists()
        assert any("Usage stats unavailable" in note for note in skipped_manifest["notes"])
        assert skipped_manifest["source"]["optional_collections_present"] == {
            "itemusages": False, "usagecoverages": False,
        }
    finally:
        client.drop_database(db_name)
        client.close()
