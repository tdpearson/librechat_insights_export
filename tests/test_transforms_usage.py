from __future__ import annotations

import json
from datetime import date, datetime, timezone

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline
from apache_beam.testing.util import assert_that, equal_to, is_empty
from apache_beam.transforms.combiners import ToList

from librechat_capture import pipeline, transforms
from librechat_capture.sources import PreflightResult

UTC = timezone.utc
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 1, 3, tzinfo=UTC)
DAY = datetime(2026, 1, 2, tzinfo=UTC)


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


def _usage(day, *, tenant="t1", kind="prompt", item_id="p1", actor="a1", uses=1, **extra):
    doc = {
        "day": day,
        "tenantId": tenant,
        "kind": kind,
        "itemId": item_id,
        "actor": actor,
        "uses": uses,
    }
    doc.update(extra)
    return doc


def test_item_usage_daily_aggregates_distinct_active_users_and_drops_actor():
    rows = [
        _usage(DAY, kind="prompt", item_id="p1", actor="actor-a", uses=2, failed=0),
        _usage(DAY, kind="prompt", item_id="p1", actor="actor-b", uses=1, failed=1),
        _usage(DAY, kind="prompt", item_id="p1", actor="actor-c", uses=0, failed=2),
        _usage(DAY, kind="prompt", item_id="p1", actor="actor-a", uses=1, failed=0),
        _usage(DAY, kind="prompt", item_id="p1", actor="", uses=1, failed=0),
        _usage(DAY, kind="prompt", item_id="p1", actor=None, uses=1, failed=0),
        _usage(DAY, kind="skill", item_id="s1", actor="actor-a", uses=3, failed=0),
        _usage(DAY, kind="tool", item_id="search", actor="actor-a", uses=1, failed=1),
        _usage(DAY, kind="call", item_id="agentA/toolX", uses=1, failed=1),
        _usage(DAY, tenant="t2", kind="prompt", item_id="p1", actor="actor-x", uses=1),
        _usage(datetime(2026, 1, 3, tzinfo=UTC), kind="prompt", item_id="p1", actor="z"),
        _usage(datetime(2025, 12, 31, tzinfo=UTC), kind="prompt", item_id="p1", actor="z"),
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 2), "kind": "prompt",
            "item_id": "p1", "uses": 6, "failed": 3, "active_users": 2,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2), "kind": "skill",
            "item_id": "s1", "uses": 3, "failed": 0, "active_users": 1,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 2), "kind": "prompt",
            "item_id": "p1", "uses": 1, "failed": 0, "active_users": 1,
        },
    ]
    keys = ["tenant_id", "day", "kind", "item_id"]
    with BeamTestPipeline() as p:
        source = p | "itemusages" >> beam.Create(rows)
        output = transforms.item_usage_daily(source, start=START, end=END)
        checked = output | "privacy" >> beam.Map(_check_item_usage_privacy)
        assert_that(
            _sorted_pcoll(checked, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def _check_item_usage_privacy(row):
    serialized = json.dumps(row, default=str)
    for forbidden in ["actor-a", "actor-b", "actor-c", "actor-x", "actor"]:
        assert forbidden not in serialized
    assert set(row) == {
        "tenant_id", "day", "kind", "item_id", "uses", "failed", "active_users",
    }
    return row


def test_tool_results_daily_aggregates_outcomes_and_distinct_actors():
    fields = dict(failed=0, timeout=0, empty=0, unstarted=0, exit=0)
    rows = [
        _usage(DAY, kind="tool", item_id="search", actor="a", uses=2,
               **{**fields, "failed": 1, "empty": 1}),
        _usage(DAY, kind="tool", item_id="search", actor="b", uses=1,
               **{**fields, "timeout": 1, "unstarted": 1, "exit": 2}),
        _usage(DAY, kind="tool", item_id="search", actor="a", uses=1, **fields),
        _usage(DAY, kind="tool", item_id="search", actor="c", uses=0,
               **{**fields, "failed": 1}),
        _usage(DAY, kind="tool", item_id="calc", actor="d", uses=1,
               **{**fields, "exit": 1}),
        _usage(DAY, kind="prompt", item_id="search", actor="a", uses=5),
        _usage(DAY, tenant="t2", kind="tool", item_id="search", actor="e", uses=3,
               **fields),
        _usage(datetime(2026, 1, 3, tzinfo=UTC), kind="tool", item_id="search", actor="z"),
    ]
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 2), "tool_id": "search",
            "calls": 4, "active_users": 2, "failed": 2, "timeout": 1,
            "empty": 1, "unstarted": 1, "exit": 2,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2), "tool_id": "calc",
            "calls": 1, "active_users": 1, "failed": 0, "timeout": 0,
            "empty": 0, "unstarted": 0, "exit": 1,
        },
        {
            "tenant_id": "t2", "day": date(2026, 1, 2), "tool_id": "search",
            "calls": 3, "active_users": 1, "failed": 0, "timeout": 0,
            "empty": 0, "unstarted": 0, "exit": 0,
        },
    ]
    keys = ["tenant_id", "day", "tool_id"]
    with BeamTestPipeline() as p:
        source = p | "itemusages" >> beam.Create(rows)
        output = transforms.tool_results_daily(source, start=START, end=END)
        checked = output | "privacy" >> beam.Map(_check_tool_results_privacy)
        assert_that(
            _sorted_pcoll(checked, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def _check_tool_results_privacy(row):
    serialized = json.dumps(row, default=str)
    assert "actor" not in row
    assert '"a"' not in serialized and '"b"' not in serialized
    assert set(row) == {
        "tenant_id", "day", "tool_id", "calls", "active_users", "failed",
        "timeout", "empty", "unstarted", "exit",
    }
    return row


def test_usage_tables_empty_inputs_produce_no_rows():
    with BeamTestPipeline() as p:
        source = p | "itemusages" >> beam.Create([])
        assert_that(
            transforms.item_usage_daily(source, start=START, end=END) | "i" >> beam.Map(lambda r: r),
            is_empty(),
        )
        # A separate branch from the same empty source.
        assert_that(
            transforms.tool_results_daily(source, start=START, end=END) | "t" >> beam.Map(lambda r: r),
            is_empty(),
        )
        assert_that(
            transforms.tool_call_outcomes_daily(source, start=START, end=END)
            | "c" >> beam.Map(lambda r: r),
            is_empty(),
        )


def test_skip_plan_signals_absent_and_empty_optional_usage_collections():
    absent = PreflightResult(
        database="librechat",
        collections_present={"messages", "conversations", "users", "transactions"},
        counts={"messages": 1, "conversations": 1, "users": 1, "transactions": 1,
                "itemusages": 0, "usagecoverages": 0},
    )
    skipped, notes = pipeline.usage_table_skip_plan(absent)
    assert skipped == {
        "item_usage_daily": "itemusages collection absent",
        "tool_results_daily": "itemusages collection absent",
        "tool_call_outcomes_daily": "itemusages collection absent",
        "usage_coverage": "usagecoverages collection absent",
    }
    assert len(notes) == 2

    empty = PreflightResult(
        database="librechat",
        collections_present={
            "messages", "conversations", "users", "transactions",
            "itemusages", "usagecoverages",
        },
        counts={"messages": 1, "conversations": 1, "users": 1, "transactions": 1,
                "itemusages": 0, "usagecoverages": 0},
    )
    skipped_empty, notes_empty = pipeline.usage_table_skip_plan(empty)
    assert skipped_empty["item_usage_daily"] == "itemusages has no rows in window"
    assert skipped_empty["usage_coverage"] == "usagecoverages has no records"
    assert len(notes_empty) == 2

    present = PreflightResult(
        database="librechat",
        collections_present={
            "messages", "conversations", "users", "transactions",
            "itemusages", "usagecoverages",
        },
        counts={"messages": 1, "conversations": 1, "users": 1, "transactions": 1,
                "itemusages": 5, "usagecoverages": 1},
        usage_coverage_rows=[{"tenantId": "t1", "retentionDays": 30}],
    )
    skipped_present, notes_present = pipeline.usage_table_skip_plan(present)
    assert skipped_present == {}
    assert notes_present == []


def test_split_call_item_id_handles_empty_agent_and_missing_slash():
    assert transforms.split_call_item_id("agentA/toolX") == ("agentA", "toolX")
    assert transforms.split_call_item_id("/toolX") == (None, "toolX")
    assert transforms.split_call_item_id("agentA/") == ("agentA", None)
    assert transforms.split_call_item_id("agentA/tool/with/slash") == (
        "agentA", "tool/with/slash"
    )
    assert transforms.split_call_item_id("no-slash") == (None, "no-slash")
    assert transforms.split_call_item_id("") == (None, None)
    assert transforms.split_call_item_id(None) == (None, None)


def test_tool_call_outcomes_daily_splits_item_id_and_sums_counters():
    rows = [
        _usage(
            DAY, kind="call", item_id="agentA/toolX", actor="", uses=1,
            failed=1, timeout=0, empty=0, unstarted=0, exit=0, auth=1,
            denied=0, rate=1, network=0, input=1, busy=0, space=0, other=0,
            rated=1, cut_off=0, nothing_relevant=1, wrong_target=0,
        ),
        _usage(
            DAY, kind="call", item_id="agentA/toolX", actor="", uses=2,
            failed=0, timeout=1, empty=0, unstarted=0, exit=1, auth=0,
            denied=1, rate=0, network=1, input=0, busy=1, space=0, other=1,
            rated=0, cut_off=1, nothing_relevant=0, wrong_target=1,
        ),
        _usage(DAY, kind="call", item_id="/toolY", uses=1, failed=1),
        _usage(DAY, kind="call", item_id="agentB/toolX", uses=1),
        _usage(DAY, kind="tool", item_id="agentA/toolX", uses=9),
        _usage(datetime(2026, 1, 3, tzinfo=UTC), kind="call", item_id="agentA/toolX", uses=9),
    ]
    zero = {
        "failed": 0, "timeout": 0, "empty": 0, "unstarted": 0, "exit": 0,
        "auth": 0, "denied": 0, "rate": 0, "network": 0, "input": 0,
        "busy": 0, "space": 0, "other": 0, "rated": 0, "cut_off": 0,
        "nothing_relevant": 0, "wrong_target": 0,
    }
    expected = [
        {
            "tenant_id": "t1", "day": date(2026, 1, 2),
            "agent_id": "agentA", "tool_id": "toolX", "calls": 3,
            "failed": 1, "timeout": 1, "empty": 0, "unstarted": 0, "exit": 1,
            "auth": 1, "denied": 1, "rate": 1, "network": 1, "input": 1,
            "busy": 1, "space": 0, "other": 1, "rated": 1, "cut_off": 1,
            "nothing_relevant": 1, "wrong_target": 1,
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2),
            "agent_id": None, "tool_id": "toolY", "calls": 1,
            **{**zero, "failed": 1},
        },
        {
            "tenant_id": "t1", "day": date(2026, 1, 2),
            "agent_id": "agentB", "tool_id": "toolX", "calls": 1,
            **zero,
        },
    ]
    keys = ["tenant_id", "day", "agent_id", "tool_id"]
    with BeamTestPipeline() as p:
        source = p | "itemusages" >> beam.Create(rows)
        output = transforms.tool_call_outcomes_daily(source, start=START, end=END)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_usage_coverage_mapping_and_transform():
    assert transforms.map_usage_coverage_row({
        "tenantId": "t1",
        "since": datetime(2025, 12, 1, 12, 0),
        "tools": date(2025, 12, 2),
        "calls": datetime(2025, 12, 3, tzinfo=UTC),
        "retentionDays": 30,
    }) == {
        "tenant_id": "t1",
        "since": datetime(2025, 12, 1, 12, tzinfo=UTC),
        "tools_since": datetime(2025, 12, 2, tzinfo=UTC),
        "calls_since": datetime(2025, 12, 3, tzinfo=UTC),
        "retention_days": 30,
    }
    assert transforms.map_usage_coverage_row({}) == {
        "tenant_id": None,
        "since": None,
        "tools_since": None,
        "calls_since": None,
        "retention_days": None,
    }
    rows = [
        {
            "tenantId": "t1",
            "since": datetime(2025, 12, 1, tzinfo=UTC),
            "tools": datetime(2025, 12, 2, tzinfo=UTC),
            "calls": datetime(2025, 12, 3, tzinfo=UTC),
            "retentionDays": 30,
        },
        {"tenantId": "t2", "since": datetime(2025, 11, 1, tzinfo=UTC)},
    ]
    expected = [
        {
            "tenant_id": "t1",
            "since": datetime(2025, 12, 1, tzinfo=UTC),
            "tools_since": datetime(2025, 12, 2, tzinfo=UTC),
            "calls_since": datetime(2025, 12, 3, tzinfo=UTC),
            "retention_days": 30,
        },
        {
            "tenant_id": "t2",
            "since": datetime(2025, 11, 1, tzinfo=UTC),
            "tools_since": None,
            "calls_since": None,
            "retention_days": None,
        },
    ]
    keys = ["tenant_id"]
    with BeamTestPipeline() as p:
        source = p | "coverage" >> beam.Create(rows)
        output = transforms.usage_coverage(source)
        assert_that(
            _sorted_pcoll(output, keys),
            equal_to([_sorted_rows(expected, keys)]),
        )


def test_usage_coverage_empty_rows_produce_no_rows():
    with BeamTestPipeline() as p:
        source = p | "coverage" >> beam.Create([])
        assert_that(transforms.usage_coverage(source), is_empty())
