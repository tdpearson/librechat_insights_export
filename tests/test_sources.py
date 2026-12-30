from __future__ import annotations

from datetime import datetime, timezone

import pytest
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline
from apache_beam.testing.util import assert_that, equal_to, is_empty

from librechat_capture import sources
from librechat_capture.config import CaptureConfig, ConfigError

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
END = datetime(2026, 2, 1, tzinfo=timezone.utc)


def make_config(**overrides) -> CaptureConfig:
    base = dict(
        mongo_uri="mongodb://reader:secret@db.example.com:27017/librechat",
        mongo_db="librechat",
        start=START,
        end=END,
        output_dir="/tmp/out",
        run_id="run-1",
        hash_secret="hash-secret",
        tenant_id=None,
        mongo_bucket_auto=False,
        parquet_codec="snappy",
        latest_conversations_limit=100,
        client_params={},
    )
    base.update(overrides)
    return CaptureConfig(**base)


class FakeCollection:
    def __init__(self, docs):
        self.docs = list(docs)
        self.count_filters = []
        self.find_calls = []

    def count_documents(self, filt):
        self.count_filters.append(filt)
        return sum(1 for doc in self.docs if _matches(doc, filt))

    def find(self, filt, projection=None):
        self.find_calls.append((filt, projection))
        rows = []
        for doc in self.docs:
            if not _matches(doc, filt):
                continue
            if projection:
                included = [k for k, v in projection.items() if v and k != "_id"]
                row = {k: doc[k] for k in included if k in doc}
            else:
                row = dict(doc)
            rows.append(row)
        return rows


class FakeDB:
    def __init__(self, collections):
        self.collections = {
            name: FakeCollection(docs) for name, docs in collections.items()
        }
        self.requested = []

    def list_collection_names(self):
        return list(self.collections)

    def __getitem__(self, name):
        self.requested.append(name)
        return self.collections[name]


class FakeClient:
    def __init__(self, db):
        self.db = db
        self.closed = False

    def __getitem__(self, name):
        assert name == "librechat"
        return self.db

    def close(self):
        self.closed = True


def _matches(doc, filt):
    for key, condition in filt.items():
        value = doc.get(key)
        if isinstance(condition, dict):
            if "$gte" in condition and (value is None or value < condition["$gte"]):
                return False
            if "$lt" in condition and (value is None or value >= condition["$lt"]):
                return False
        elif value != condition:
            return False
    return True


def _doc(day_time, tenant="t1", **extra):
    return {"createdAt": day_time, "day": day_time, "tenantId": tenant, **extra}


def test_collection_constants():
    assert sources.REQUIRED_COLLECTIONS == (
        "messages", "conversations", "users", "transactions",
    )
    assert sources.OPTIONAL_COLLECTIONS == ("itemusages", "usagecoverages")


def test_projections_are_inclusion_only_and_exclude_sensitive_fields():
    assert set(sources.PROJECTION_FIELDS) == set(sources.ALL_COLLECTIONS)
    forbidden = {
        "text", "content", "title", "attachments", "files", "email", "name",
        "password", "metadata", "result", "messages", "lastUsed", "expiresAt",
    }
    for collection in sources.ALL_COLLECTIONS:
        fields = set(sources.PROJECTION_FIELDS[collection])
        assert not (fields & forbidden), collection
        for field_name in fields:
            assert "email" not in field_name
            assert "password" not in field_name
        projection = sources.projection_for(collection)
        assert projection["_id"] == 0
        assert set(projection) - {"_id"} == fields
        assert set(projection.values()) <= {0, 1}
        assert any(v == 1 for k, v in projection.items() if k != "_id")
        beam_projection = sources.beam_projection_for(collection)
        assert beam_projection["_id"] == 1
        assert set(beam_projection) - {"_id"} == fields
        assert set(beam_projection.values()) <= {0, 1}

    assert {"user", "conversationId", "isCreatedByUser", "createdAt", "tenantId",
            "model", "endpoint", "tokenCount", "error", "unfinished",
            "finish_reason", "feedback"} == set(sources.PROJECTION_FIELDS["messages"])
    assert {"conversationId", "agent_id", "tenantId", "createdAt", "updatedAt",
            "isTemporary"} == set(sources.PROJECTION_FIELDS["conversations"])
    assert set(sources.PROJECTION_FIELDS["users"]) == {"createdAt", "tenantId"}
    assert "user" not in sources.PROJECTION_FIELDS["transactions"]
    assert "actor" in sources.PROJECTION_FIELDS["itemusages"]
    assert set(sources.PROJECTION_FIELDS["usagecoverages"]) == {
        "tenantId", "since", "tools", "calls", "retentionDays",
    }
    with pytest.raises(KeyError):
        sources.projection_for("unknown")


def test_window_filters_use_created_at_or_day_and_optional_tenant():
    naive_start = datetime(2026, 1, 1, 0, 0)
    naive_end = datetime(2026, 2, 1, 0, 0)
    assert sources.window_filter("messages", naive_start, naive_end) == {
        "createdAt": {
            "$gte": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "$lt": datetime(2026, 2, 1, tzinfo=timezone.utc),
        }
    }
    assert sources.window_filter("conversations", START, END, "acme") == {
        "createdAt": {"$gte": START, "$lt": END},
        "tenantId": "acme",
    }
    assert sources.window_filter("users", START, END)["createdAt"]["$gte"] == START
    assert sources.window_filter("transactions", START, END)["createdAt"]["$lt"] == END
    assert sources.window_filter("itemusages", START, END, "acme") == {
        "day": {"$gte": START, "$lt": END},
        "tenantId": "acme",
    }
    assert sources.window_filter("usagecoverages", START, END) == {}
    assert sources.window_filter("usagecoverages", START, END, "acme") == {
        "tenantId": "acme"
    }
    with pytest.raises(KeyError):
        sources.window_filter("nope", START, END)


def test_preflight_counts_filters_and_missing_optional_collections():
    db = FakeDB({
        "messages": [
            _doc(datetime(2026, 1, 10, tzinfo=timezone.utc), "t1"),
            _doc(datetime(2026, 1, 20, tzinfo=timezone.utc), "t1"),
            _doc(datetime(2026, 1, 20, tzinfo=timezone.utc), "t2"),
            _doc(datetime(2025, 12, 31, tzinfo=timezone.utc), "t1"),
        ],
        "conversations": [_doc(datetime(2026, 1, 10, tzinfo=timezone.utc), "t1")],
        "users": [_doc(datetime(2026, 1, 5, tzinfo=timezone.utc), "t1")],
        "transactions": [],
    })
    client = FakeClient(db)
    config = make_config(tenant_id="t1")
    result = sources.run_preflight(config, client=client)
    assert result.database == "librechat"
    assert result.counts == {
        "messages": 2,
        "conversations": 1,
        "users": 1,
        "transactions": 0,
        "itemusages": 0,
        "usagecoverages": 0,
    }
    assert result.optional_collections_present == {
        "itemusages": False, "usagecoverages": False,
    }
    assert result.item_usage_available is False
    assert result.usage_coverage_available is False
    assert result.collections_read == ["messages", "conversations", "users"]
    # Tenant and window filters applied to every count.
    msg_filter = db.collections["messages"].count_filters[0]
    assert msg_filter["tenantId"] == "t1"
    assert msg_filter["createdAt"] == {"$gte": START, "$lt": END}
    # Injected client was not closed by us.
    assert client.closed is False


def test_preflight_detects_optional_collections_and_reads_coverage_rows():
    db = FakeDB({
        "messages": [], "conversations": [], "users": [], "transactions": [],
        "itemusages": [
            {
                "tenantId": "t1", "kind": "prompt", "itemId": "p1",
                "day": datetime(2026, 1, 15, tzinfo=timezone.utc),
                "actor": "actor-hash", "uses": 2, "failed": 0,
            },
            {
                "tenantId": "t2", "kind": "prompt", "itemId": "p1",
                "day": datetime(2026, 1, 15, tzinfo=timezone.utc),
                "actor": "other", "uses": 1,
            },
        ],
        "usagecoverages": [
            {
                "tenantId": "t1", "since": datetime(2025, 12, 1, tzinfo=timezone.utc),
                "tools": datetime(2025, 12, 2, tzinfo=timezone.utc),
                "calls": datetime(2025, 12, 3, tzinfo=timezone.utc),
                "retentionDays": 30, "_id": "ignored",
            },
            {"tenantId": "t2", "since": datetime(2025, 12, 1, tzinfo=timezone.utc)},
        ],
    })
    config = make_config(tenant_id="t1")
    result = sources.run_preflight(config, client=FakeClient(db))
    assert result.optional_collections_present == {"itemusages": True, "usagecoverages": True}
    assert result.counts["itemusages"] == 1
    assert result.counts["usagecoverages"] == 1
    assert result.item_usage_available is True
    assert result.usage_coverage_available is True
    assert result.collections_read == ["itemusages", "usagecoverages"]
    filt, projection = db.collections["usagecoverages"].find_calls[0]
    assert filt == {"tenantId": "t1"}
    assert projection == sources.projection_for("usagecoverages")
    assert "_id" not in result.usage_coverage_rows[0]
    assert result.usage_coverage_rows[0]["retentionDays"] == 30
    item_filter = db.collections["itemusages"].count_filters[0]
    assert "day" in item_filter and item_filter["tenantId"] == "t1"


def test_preflight_optional_collection_present_but_empty_is_unavailable():
    db = FakeDB({
        "messages": [], "conversations": [], "users": [], "transactions": [],
        "itemusages": [], "usagecoverages": [],
    })
    result = sources.run_preflight(make_config(), client=FakeClient(db))
    assert result.optional_collections_present == {"itemusages": True, "usagecoverages": True}
    assert result.item_usage_available is False
    assert result.usage_coverage_available is False


def test_preflight_missing_required_collection_raises_actionable_error():
    db = FakeDB({
        "messages": [], "conversations": [], "users": [],
    })
    with pytest.raises(sources.PreflightError) as exc_info:
        sources.run_preflight(make_config(), client=FakeClient(db))
    message = str(exc_info.value)
    assert "transactions" in message
    assert "messages" in message
    assert "mongodb://" not in message


def test_preflight_opens_and_closes_client_with_params(monkeypatch):
    db = FakeDB({
        "messages": [], "conversations": [], "users": [], "transactions": [],
    })
    fake_client = FakeClient(db)
    calls = []

    def fake_mongo_client(uri, **kwargs):
        calls.append((uri, kwargs))
        return fake_client

    monkeypatch.setattr(sources.pymongo, "MongoClient", fake_mongo_client)
    config = make_config(client_params={"readPreference": "secondary"})
    sources.run_preflight(config)
    assert len(calls) == 1
    uri, kwargs = calls[0]
    assert uri == config.mongo_uri
    assert kwargs == {
        "readPreference": "secondary",
        "serverSelectionTimeoutMS": 5000,
    }
    assert fake_client.closed is True

    calls.clear()
    sources.run_preflight(config, client_params={"serverSelectionTimeoutMS": 123})
    assert calls[0][1]["serverSelectionTimeoutMS"] == 123


def test_preflight_rejects_missing_secret_before_connecting(monkeypatch):
    def fail_client(*args, **kwargs):
        raise AssertionError("MongoClient must not be created without a secret")

    monkeypatch.setattr(sources.pymongo, "MongoClient", fail_client)
    config = make_config(hash_secret="")
    with pytest.raises(ConfigError, match="hash_secret"):
        sources.run_preflight(config)


def test_make_mongo_read_forwards_projection_filter_bucket_auto_and_params():
    config = make_config(mongo_bucket_auto=True)
    transform = sources.make_mongo_read(
        config,
        "messages",
        bucket_auto=False,
        client_params={"serverSelectionTimeoutMS": 222},
    )
    src = transform._mongo_source
    assert src.uri == config.mongo_uri
    assert src.db == "librechat"
    assert src.coll == "messages"
    assert src.filter == sources.window_filter("messages", START, END)
    assert src.projection == sources.beam_projection_for("messages")
    assert src.projection["_id"] == 1
    assert src.bucket_auto is False
    assert src.spec["serverSelectionTimeoutMS"] == 222
    assert "driver" in src.spec  # added by Beam to its own copy

    custom_filter = {"createdAt": {"$gte": START}, "tenantId": "x"}
    custom_projection = ["createdAt", "tenantId"]
    transform2 = sources.make_mongo_read(
        config, "messages", filter=custom_filter, projection=custom_projection
    )
    src2 = transform2._mongo_source
    assert src2.filter == custom_filter
    assert src2.projection == custom_projection
    assert src2.bucket_auto is True


def test_read_branch_empty_slice_does_not_construct_read(monkeypatch):
    def fail_make_mongo_read(*args, **kwargs):
        raise AssertionError("make_mongo_read must not be called for empty slices")

    monkeypatch.setattr(sources, "make_mongo_read", fail_make_mongo_read)
    with BeamTestPipeline() as p:
        pcoll = sources.read_branch(
            p, "Read messages", make_config(), "messages", has_rows=False
        )
        assert_that(pcoll, is_empty())


def test_read_branch_non_empty_forwards_arguments(monkeypatch):
    captured = {}

    def fake_make_mongo_read(config, collection, **kwargs):
        captured["config"] = config
        captured["collection"] = collection
        captured["kwargs"] = kwargs
        import apache_beam as beam

        return beam.Create([{"_id": "internal-id", "ok": True}])

    monkeypatch.setattr(sources, "make_mongo_read", fake_make_mongo_read)
    config = make_config()
    custom_filter = {"createdAt": {"$gte": START}}
    projection = ["createdAt"]
    with BeamTestPipeline() as p:
        pcoll = sources.read_branch(
            p,
            "Read messages",
            config,
            "messages",
            has_rows=True,
            projection=projection,
            filter=custom_filter,
            bucket_auto=True,
            client_params={"serverSelectionTimeoutMS": 9},
        )
        assert_that(pcoll, equal_to([{"ok": True}]))
    assert captured["config"] is config
    assert captured["collection"] == "messages"
    assert captured["kwargs"] == {
        "projection": projection,
        "filter": custom_filter,
        "bucket_auto": True,
        "client_params": {"serverSelectionTimeoutMS": 9},
    }
