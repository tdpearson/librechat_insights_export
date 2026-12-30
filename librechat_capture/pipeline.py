"""Beam pipeline assembly and capture orchestration."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Callable, Mapping

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

from librechat_capture import schemas, sources, transforms, writer
from librechat_capture.config import CaptureConfig, ensure_utc, validate_config
from librechat_capture.hashing import require_hash_secret
from librechat_capture.sources import PreflightResult

LOGGER = logging.getLogger(__name__)


def usage_table_skip_plan(preflight: PreflightResult) -> tuple[dict[str, str], list[str]]:
    """Return skipped optional usage tables with reasons plus manifest notes."""
    skipped: dict[str, str] = {}
    notes: list[str] = []

    if not preflight.item_usage_available:
        if "itemusages" not in preflight.collections_present:
            reason = "itemusages collection absent"
        else:
            reason = "itemusages has no rows in window"
        for table_name in schemas.USAGE_STATS_TABLES:
            skipped[table_name] = reason
        notes.append(
            "Usage stats unavailable ("
            + reason
            + "); skipped: "
            + ", ".join(schemas.USAGE_STATS_TABLES)
            + "."
        )

    if not preflight.usage_coverage_available:
        if "usagecoverages" not in preflight.collections_present:
            reason = "usagecoverages collection absent"
        else:
            reason = "usagecoverages has no records"
        skipped[schemas.USAGE_COVERAGE_TABLE] = reason
        notes.append(
            "Usage coverage unavailable (" + reason + "); skipped: "
            + schemas.USAGE_COVERAGE_TABLE + "."
        )

    return skipped, notes


def manifest_notes(preflight: PreflightResult) -> tuple[dict[str, str], list[str]]:
    """Build skipped-table mapping and notes for the manifest."""
    skipped, notes = usage_table_skip_plan(preflight)
    if not preflight.has_rows(sources.COLLECTION_TRANSACTIONS):
        notes.append(
            "No token transaction records in window; spend_daily is empty and "
            "spend data was unavailable."
        )
    if not preflight.has_rows(sources.COLLECTION_MESSAGES):
        notes.append(
            "No message records in window; message-derived tables are empty."
        )
    return skipped, notes


def _synthetic_preflight(
    records: Mapping[str, list[dict]], config: CaptureConfig
) -> PreflightResult:
    present = set(sources.REQUIRED_COLLECTIONS)
    for optional in sources.OPTIONAL_COLLECTIONS:
        if optional in records:
            present.add(optional)
    counts = {
        collection: len(records.get(collection, []))
        for collection in sources.REQUIRED_COLLECTIONS
    }
    counts[sources.COLLECTION_ITEMUSAGES] = len(records.get(sources.COLLECTION_ITEMUSAGES, []))
    coverage_rows = list(records.get(sources.COLLECTION_USAGECOVERAGES, []))
    counts[sources.COLLECTION_USAGECOVERAGES] = len(coverage_rows)
    return PreflightResult(
        database=config.mongo_db,
        collections_present=present,
        counts=counts,
        usage_coverage_rows=coverage_rows,
    )


def _synthetic_read(pipeline, collection: str, records: Mapping[str, list[dict]]):
    rows = list(records.get(collection, []))
    return pipeline | f"Synthetic read {collection}" >> beam.Create(rows)


def assemble_tables(
    pipeline,
    config: CaptureConfig,
    preflight: PreflightResult,
    *,
    synthetic_records: Mapping[str, list[dict]] | None = None,
    client_params: dict | None = None,
):
    """Build all table PCollections for the given pipeline and preflight result."""
    require_hash_secret(config.hash_secret)

    if synthetic_records is not None:
        required_reads = {
            collection: _synthetic_read(pipeline, collection, synthetic_records)
            for collection in sources.REQUIRED_COLLECTIONS
        }
    else:
        required_reads = {
            collection: sources.read_branch(
                pipeline,
                f"Read {collection}",
                config,
                collection,
                has_rows=preflight.has_rows(collection),
                client_params=client_params,
            )
            for collection in sources.REQUIRED_COLLECTIONS
        }

    messages = required_reads[sources.COLLECTION_MESSAGES]
    conversations = required_reads[sources.COLLECTION_CONVERSATIONS]
    users = required_reads[sources.COLLECTION_USERS]
    transactions = required_reads[sources.COLLECTION_TRANSACTIONS]

    start = config.start
    end = config.end
    secret = config.hash_secret

    tables = {
        "activity_hourly": transforms.activity_hourly(messages, start=start, end=end),
        "activity_daily": transforms.activity_daily(
            messages, users, start=start, end=end
        ),
        "messages_daily": transforms.messages_daily(messages, start=start, end=end),
        "spend_daily": transforms.spend_daily(transactions, start=start, end=end),
        "agent_usage_daily": transforms.agent_usage_daily(
            messages, conversations, start=start, end=end
        ),
        "quality_daily": transforms.quality_daily(messages, start=start, end=end),
        "top_users": transforms.top_users(
            messages, secret=secret, start=start, end=end
        ),
        "gone_quiet_users": transforms.gone_quiet_users(
            messages, secret=secret, start=start, end=end
        ),
        "latest_conversations": transforms.latest_conversations(
            messages,
            conversations,
            secret=secret,
            limit=config.latest_conversations_limit,
            start=start,
            end=end,
        ),
    }

    if preflight.item_usage_available:
        if synthetic_records is not None:
            itemusages = _synthetic_read(
                pipeline, sources.COLLECTION_ITEMUSAGES, synthetic_records
            )
        else:
            itemusages = sources.read_branch(
                pipeline,
                f"Read {sources.COLLECTION_ITEMUSAGES}",
                config,
                sources.COLLECTION_ITEMUSAGES,
                has_rows=True,
                client_params=client_params,
            )
        tables["item_usage_daily"] = transforms.item_usage_daily(
            itemusages, start=start, end=end
        )
        tables["tool_results_daily"] = transforms.tool_results_daily(
            itemusages, start=start, end=end
        )
        tables["tool_call_outcomes_daily"] = transforms.tool_call_outcomes_daily(
            itemusages, start=start, end=end
        )

    if preflight.usage_coverage_available:
        if synthetic_records is not None:
            coverage_source = _synthetic_read(
                pipeline, sources.COLLECTION_USAGECOVERAGES, synthetic_records
            )
        else:
            coverage_source = pipeline | "Usage coverage rows" >> beam.Create(
                list(preflight.usage_coverage_rows)
            )
        tables["usage_coverage"] = transforms.usage_coverage(coverage_source)

    skipped_tables, notes = manifest_notes(preflight)
    return tables, skipped_tables, notes


def _default_pipeline_factory(options: PipelineOptions):
    return beam.Pipeline(options=options)


def run_capture(
    config: CaptureConfig,
    *,
    pipeline_options: PipelineOptions | None = None,
    preflight: PreflightResult | None = None,
    client=None,
    client_params: dict | None = None,
    synthetic_records: Mapping[str, list[dict]] | None = None,
    pipeline_factory: Callable | None = None,
    now: datetime | None = None,
    logger: logging.Logger | None = None,
) -> str:
    """Run a full capture and publish an atomic run directory.

    Returns the final run directory path as a string.
    """
    log = logger or LOGGER
    # Fail fast before any MongoDB connection or filesystem staging.
    validate_config(config)
    require_hash_secret(config.hash_secret)

    if preflight is None:
        if synthetic_records is not None:
            preflight = _synthetic_preflight(synthetic_records, config)
        else:
            preflight = sources.run_preflight(
                config, client=client, client_params=client_params
            )

    options = pipeline_options if pipeline_options is not None else PipelineOptions([])
    factory = pipeline_factory or _default_pipeline_factory

    with writer.staged_run(config.output_dir, config.run_id) as paths:
        pipeline = factory(options)
        with pipeline as p:
            tables, skipped_tables, notes = assemble_tables(
                p,
                config,
                preflight,
                synthetic_records=synthetic_records,
                client_params=client_params,
            )
            for table_name in schemas.TABLE_ORDER:
                if table_name in skipped_tables:
                    continue
                writer.write_table_to_parquet(
                    tables[table_name],
                    paths.staging,
                    table_name,
                    codec=config.parquet_codec,
                )

        written_tables = [
            name for name in schemas.TABLE_ORDER if name not in skipped_tables
        ]
        writer.ensure_table_files(
            paths.staging, written_tables, codec=config.parquet_codec
        )

        generated_at = ensure_utc(now) if now is not None else writer.utc_now()
        manifest = writer.build_manifest(
            paths.staging,
            run_id=config.run_id,
            generated_at=generated_at,
            start=config.start,
            end=config.end,
            database=config.mongo_db,
            collections_read=preflight.collections_read,
            optional_collections_present=preflight.optional_collections_present,
            skipped_tables=skipped_tables,
            notes=notes,
        )
        writer.write_manifest(paths.staging, manifest)
        final_path = writer.publish_run(paths.staging, paths.final)
        log.info(
            "Published capture run %s with %d tables to %s",
            config.run_id,
            len(written_tables),
            final_path,
        )
        return str(final_path)
