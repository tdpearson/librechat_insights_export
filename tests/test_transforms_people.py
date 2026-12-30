from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline
from apache_beam.testing.util import assert_that, equal_to, is_empty
from apache_beam.transforms.combiners import ToList

from librechat_capture import hashing, transforms

UTC = timezone.utc
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 3, 1, tzinfo=UTC)
SECRET = "test-hash-secret"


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


def _msg(created_at, *, tenant="t1", user="u1", conversation="c1", token_count=0, **extra):
    doc = {
        "createdAt": created_at,
        "tenantId": tenant,
        "user": user,
        "conversationId": conversation,
        "isCreatedByUser": False,
        "tokenCount": token_count,
    }
    doc.update(extra)
    return doc


def test_top_users_aggregates_hashed_keys_messages_and_distinct_conversations():
    messages = [
        _msg(datetime(2026, 1, 2, tzinfo=UTC), user="raw-user-1", conversation="c1"),
        _msg(datetime(2026, 1, 3, tzinfo=UTC), user="raw-user-1", conversation="c2"),
        _msg(datetime(2026, 1, 4, tzinfo=UTC), user="raw-user-1", conversation="c1"),
        _msg(datetime(2026, 1, 5, tzinfo=UTC), user="raw-user-2", conversation="c3", tenant="t2"),
        _msg(datetime(2026, 1, 6, tzinfo=UTC), user="raw-user-2", conversation=None, tenant="t2"),
        _msg(datetime(2026, 1, 7, tzinfo=UTC), user=None, conversation="c9"),
        _msg(END, user="raw-user-1", conversation="c1"),
        _msg(START - timedelta(days=1), user="raw-user-1", conversation="c1"),
    ]
    key1 = hashing.user_key(SECRET, "raw-user-1")
    key2 = hashing.user_key(SECRET, "raw-user-2")
    expected = [
        {"tenant_id": "t1", "user_key": key1, "messages": 3, "conversations": 2},
        {"tenant_id": "t2", "user_key": key2, "messages": 2, "conversations": 1},
    ]
    keys = ["tenant_id", "user_key"]
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.top_users(source, secret=SECRET, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_top_users_does_not_leak_raw_identifiers_names_emails_or_secret():
    messages = [
        _msg(
            datetime(2026, 1, 2, tzinfo=UTC),
            user="raw-user-1",
            conversation="c1",
            name="Alice Example",
            email="alice@example.com",
            text="private message",
        )
    ]
    key1 = hashing.user_key(SECRET, "raw-user-1")
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.top_users(source, secret=SECRET, start=START, end=END)
        output | "inspect" >> beam.Map(lambda row: _check_privacy(row, key1))
        # Assert one row exists with the key and no forbidden content.
        assert_that(
            output | "keys" >> beam.Map(lambda row: row["user_key"]),
            equal_to([key1]),
        )


def _check_privacy(row, expected_key):
    assert row["user_key"] == expected_key
    serialized = json.dumps(row, default=str)
    for forbidden in [
        "raw-user-1", "Alice Example", "alice@example.com",
        "private message", SECRET,
    ]:
        assert forbidden not in serialized
    assert set(row) == {"tenant_id", "user_key", "messages", "conversations"}
    return row


def test_gone_quiet_users_28_day_boundary_and_max_last_message():
    # 28 days before END: reaches exactly END (exclusive) -> excluded.
    boundary_excluded = END - timedelta(days=28)
    boundary_included = END - timedelta(days=28) - timedelta(seconds=1)
    messages = [
        # Included user with multiple messages; last one is used.
        _msg(datetime(2026, 1, 5, tzinfo=UTC), user="u_include"),
        _msg(datetime(2026, 1, 20, 12, tzinfo=UTC), user="u_include"),
        _msg(boundary_excluded, user="u_boundary_excluded"),
        _msg(boundary_included, user="u_boundary_included"),
        _msg(END - timedelta(days=1), user="u_too_recent"),
        # Outside the window: not considered.
        _msg(START - timedelta(days=1), user="u_before"),
        _msg(END, user="u_at_end"),
    ]
    include_key = hashing.user_key(SECRET, "u_include")
    boundary_key = hashing.user_key(SECRET, "u_boundary_included")
    expected = [
        {
            "tenant_id": "t1",
            "user_key": include_key,
            "last_message_at_utc": datetime(2026, 1, 20, 12, tzinfo=UTC),
        },
        {
            "tenant_id": "t1",
            "user_key": boundary_key,
            "last_message_at_utc": boundary_included,
        },
    ]
    keys = ["tenant_id", "user_key"]
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.gone_quiet_users(
            source, secret=SECRET, start=START, end=END
        )
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_gone_quiet_users_window_boundary_allows_exact_start_plus_28():
    # A last message very early in a short window can reach 28 days at start+28.
    short_start = datetime(2026, 1, 1, tzinfo=UTC)
    short_end = datetime(2026, 2, 1, tzinfo=UTC)
    last = short_start + timedelta(days=1)
    messages = [_msg(last, user="u_early")]
    expected = [{
        "tenant_id": "t1",
        "user_key": hashing.user_key(SECRET, "u_early"),
        "last_message_at_utc": last,
    }]
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create(messages)
        output = transforms.gone_quiet_users(
            source, secret=SECRET, start=short_start, end=short_end
        )
        assert_that(output, equal_to(expected))


def test_gone_quiet_users_requires_window():
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create([])
        try:
            transforms.gone_quiet_users(source, secret=SECRET, start=None, end=END)
        except ValueError as exc:
            assert "start and end" in str(exc)
        else:
            raise AssertionError("expected ValueError")


def test_latest_conversations_orders_descending_caps_limit_and_hashes_users():
    messages = [
        _msg(datetime(2026, 1, 2, tzinfo=UTC), conversation="c1", token_count=1),
        _msg(datetime(2026, 1, 4, tzinfo=UTC), conversation="c2", token_count=2),
        _msg(datetime(2026, 1, 4, 1, tzinfo=UTC), conversation="c2", token_count=3),
        _msg(datetime(2026, 1, 3, tzinfo=UTC), conversation="c3", token_count=4),
        _msg(datetime(2026, 1, 5, tzinfo=UTC), conversation="c4", token_count=5),
        # Message outside window and message missing conversation are excluded.
        _msg(END, conversation="c5", token_count=100),
        _msg(datetime(2026, 1, 6, tzinfo=UTC), conversation=None, token_count=100),
    ]
    conversations = [
        {"tenantId": "t1", "conversationId": "c1", "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
         "updatedAt": datetime(2026, 1, 2, tzinfo=UTC), "isTemporary": False},
        {"tenantId": "t1", "conversationId": "c2", "createdAt": datetime(2025, 12, 20, tzinfo=UTC),
         "updatedAt": datetime(2026, 1, 4, tzinfo=UTC), "isTemporary": True},
        {"tenantId": "t1", "conversationId": "c3", "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
         "updatedAt": datetime(2026, 1, 3, tzinfo=UTC), "isTemporary": False},
        {"tenantId": "t1", "conversationId": "c4", "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
         "updatedAt": datetime(2026, 1, 5, tzinfo=UTC), "isTemporary": False},
    ]
    with BeamTestPipeline() as p:
        msg_pcoll = p | "messages" >> beam.Create(messages)
        conv_pcoll = p | "conversations" >> beam.Create(conversations)
        output = transforms.latest_conversations(
            msg_pcoll, conv_pcoll, secret=SECRET, limit=2, start=START, end=END
        )
        ordered = output | "collect" >> ToList()
        assert_that(
            ordered,
            equal_to([[
                {
                    "tenant_id": "t1",
                    "conversation_id": "c4",
                    "user_key": hashing.user_key(SECRET, "u1"),
                    "created_at_utc": datetime(2026, 1, 1, tzinfo=UTC),
                    "updated_at_utc": datetime(2026, 1, 5, tzinfo=UTC),
                    "last_message_at_utc": datetime(2026, 1, 5, tzinfo=UTC),
                    "message_count": 1,
                    "token_count": 5,
                    "is_temporary": False,
                },
                {
                    "tenant_id": "t1",
                    "conversation_id": "c2",
                    "user_key": hashing.user_key(SECRET, "u1"),
                    "created_at_utc": datetime(2025, 12, 20, tzinfo=UTC),
                    "updated_at_utc": datetime(2026, 1, 4, tzinfo=UTC),
                    "last_message_at_utc": datetime(2026, 1, 4, 1, tzinfo=UTC),
                    "message_count": 2,
                    "token_count": 5,
                    "is_temporary": True,
                },
            ]]),
        )


def test_latest_conversations_multi_tenant_null_metadata_and_privacy():
    messages = [
        _msg(
            datetime(2026, 1, 4, tzinfo=UTC), tenant="t1", user="raw-u1",
            conversation="c_with_meta", token_count=10, text="secret message text",
            phone="555-0000",
        ),
        _msg(
            datetime(2026, 1, 3, tzinfo=UTC), tenant="t1", user="raw-u2",
            conversation="c_missing_meta", token_count=4,
        ),
        _msg(
            datetime(2026, 1, 2, tzinfo=UTC), tenant="t2", user="raw-u3",
            conversation="c_t2", token_count=3,
        ),
    ]
    conversations = [
        {
            "tenantId": "t1", "conversationId": "c_with_meta", "agent_id": "agent-1",
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 4, tzinfo=UTC),
            "isTemporary": False,
            "title": "Secret conversation title",
        },
        {
            "tenantId": "t2", "conversationId": "c_t2", "agent_id": None,
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 2, tzinfo=UTC),
            "isTemporary": True,
        },
        {
            "tenantId": "t1", "conversationId": "c_no_messages",
            "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
            "updatedAt": datetime(2026, 1, 1, tzinfo=UTC),
            "isTemporary": False,
        },
    ]
    keys = ["tenant_id", "conversation_id"]
    with BeamTestPipeline() as p:
        msg_pcoll = p | "messages" >> beam.Create(messages)
        conv_pcoll = p | "conversations" >> beam.Create(conversations)
        output = transforms.latest_conversations(
            msg_pcoll, conv_pcoll, secret=SECRET, limit=10, start=START, end=END
        )
        checked = output | "privacy check" >> beam.Map(_check_latest_privacy)
        assert_that(
            _sorted_pcoll(checked, keys),
            equal_to([_sorted_rows([
                {
                    "tenant_id": "t1",
                    "conversation_id": "c_with_meta",
                    "user_key": hashing.user_key(SECRET, "raw-u1"),
                    "created_at_utc": datetime(2026, 1, 1, tzinfo=UTC),
                    "updated_at_utc": datetime(2026, 1, 4, tzinfo=UTC),
                    "last_message_at_utc": datetime(2026, 1, 4, tzinfo=UTC),
                    "message_count": 1,
                    "token_count": 10,
                    "is_temporary": False,
                },
                {
                    "tenant_id": "t1",
                    "conversation_id": "c_missing_meta",
                    "user_key": hashing.user_key(SECRET, "raw-u2"),
                    "created_at_utc": None,
                    "updated_at_utc": None,
                    "last_message_at_utc": datetime(2026, 1, 3, tzinfo=UTC),
                    "message_count": 1,
                    "token_count": 4,
                    "is_temporary": None,
                },
                {
                    "tenant_id": "t2",
                    "conversation_id": "c_t2",
                    "user_key": hashing.user_key(SECRET, "raw-u3"),
                    "created_at_utc": datetime(2026, 1, 1, tzinfo=UTC),
                    "updated_at_utc": datetime(2026, 1, 2, tzinfo=UTC),
                    "last_message_at_utc": datetime(2026, 1, 2, tzinfo=UTC),
                    "message_count": 1,
                    "token_count": 3,
                    "is_temporary": True,
                },
            ], keys)]),
        )


def _check_latest_privacy(row):
    serialized = json.dumps(row, default=str)
    for forbidden in [
        "raw-u1", "raw-u2", "raw-u3", "secret message text",
        "Secret conversation title", "555-0000", SECRET, "email", "name",
    ]:
        assert forbidden not in serialized
    assert set(row) == {
        "tenant_id", "conversation_id", "user_key", "created_at_utc",
        "updated_at_utc", "last_message_at_utc", "message_count",
        "token_count", "is_temporary",
    }
    return row


def test_latest_conversations_without_messages_is_empty():
    conversations = [{
        "tenantId": "t1", "conversationId": "c1",
        "createdAt": datetime(2026, 1, 1, tzinfo=UTC),
        "updatedAt": datetime(2026, 1, 1, tzinfo=UTC), "isTemporary": False,
    }]
    with BeamTestPipeline() as p:
        msg_pcoll = p | "messages" >> beam.Create([])
        conv_pcoll = p | "conversations" >> beam.Create(conversations)
        output = transforms.latest_conversations(
            msg_pcoll, conv_pcoll, secret=SECRET, limit=10, start=START, end=END
        )
        assert_that(output, is_empty())


def test_people_transforms_reject_missing_secret():
    with BeamTestPipeline() as p:
        source = p | "messages" >> beam.Create([])
        try:
            transforms.top_users(source, secret="", start=START, end=END)
        except Exception as exc:  # ConfigError subclasses ValueError
            assert "hash_secret" in str(exc)
        else:
            raise AssertionError("expected missing secret error")
