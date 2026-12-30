"""MongoDB collection metadata, projections, window filters, and preflight checks."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Sequence

import apache_beam as beam
import pymongo
from apache_beam.io.mongodbio import ReadFromMongoDB

from librechat_capture.config import CaptureConfig, ensure_utc, validate_config

COLLECTION_MESSAGES = "messages"
COLLECTION_CONVERSATIONS = "conversations"
COLLECTION_USERS = "users"
COLLECTION_TRANSACTIONS = "transactions"
COLLECTION_ITEMUSAGES = "itemusages"
COLLECTION_USAGECOVERAGES = "usagecoverages"

REQUIRED_COLLECTIONS: tuple[str, ...] = (
    COLLECTION_MESSAGES,
    COLLECTION_CONVERSATIONS,
    COLLECTION_USERS,
    COLLECTION_TRANSACTIONS,
)
OPTIONAL_COLLECTIONS: tuple[str, ...] = (COLLECTION_ITEMUSAGES, COLLECTION_USAGECOVERAGES)
ALL_COLLECTIONS: tuple[str, ...] = (*REQUIRED_COLLECTIONS, *OPTIONAL_COLLECTIONS)
EVENT_COLLECTIONS: frozenset[str] = frozenset(REQUIRED_COLLECTIONS)

# Inclusion-only field allow-lists. Sensitive text/PII fields are never listed.
PROJECTION_FIELDS: dict[str, tuple[str, ...]] = {
    COLLECTION_MESSAGES: (
        "user",
        "conversationId",
        "isCreatedByUser",
        "createdAt",
        "tenantId",
        "model",
        "endpoint",
        "tokenCount",
        "error",
        "unfinished",
        "finish_reason",
        "feedback",
    ),
    COLLECTION_CONVERSATIONS: (
        "conversationId",
        "agent_id",
        "tenantId",
        "createdAt",
        "updatedAt",
        "isTemporary",
    ),
    COLLECTION_USERS: (
        "createdAt",
        "tenantId",
    ),
    COLLECTION_TRANSACTIONS: (
        "tokenType",
        "model",
        "context",
        "rawAmount",
        "tokenValue",
        "inputTokens",
        "writeTokens",
        "readTokens",
        "createdAt",
        "tenantId",
    ),
    COLLECTION_ITEMUSAGES: (
        "tenantId",
        "kind",
        "itemId",
        "day",
        "actor",
        "uses",
        "failed",
        "timeout",
        "empty",
        "unstarted",
        "exit",
        "auth",
        "denied",
        "rate",
        "network",
        "input",
        "busy",
        "space",
        "other",
        "rated",
        "cut_off",
        "nothing_relevant",
        "wrong_target",
    ),
    COLLECTION_USAGECOVERAGES: (
        "tenantId",
        "since",
        "tools",
        "calls",
        "retentionDays",
    ),
}

DEFAULT_SERVER_SELECTION_TIMEOUT_MS = 5000


class PreflightError(RuntimeError):
    """Raised when the source MongoDB database cannot support a capture."""


@dataclass
class PreflightResult:
    database: str
    collections_present: set[str]
    counts: dict[str, int]
    usage_coverage_rows: list[dict] = field(default_factory=list)

    @property
    def optional_collections_present(self) -> dict[str, bool]:
        return {
            name: name in self.collections_present for name in OPTIONAL_COLLECTIONS
        }

    @property
    def item_usage_available(self) -> bool:
        return (
            COLLECTION_ITEMUSAGES in self.collections_present
            and self.counts.get(COLLECTION_ITEMUSAGES, 0) > 0
        )

    @property
    def usage_coverage_available(self) -> bool:
        return bool(self.usage_coverage_rows)

    def has_rows(self, collection: str) -> bool:
        return self.counts.get(collection, 0) > 0

    @property
    def collections_read(self) -> list[str]:
        read: list[str] = []
        for name in REQUIRED_COLLECTIONS:
            if self.has_rows(name):
                read.append(name)
        if self.item_usage_available:
            read.append(COLLECTION_ITEMUSAGES)
        if self.usage_coverage_available:
            read.append(COLLECTION_USAGECOVERAGES)
        return read


def projection_for(collection: str) -> dict[str, int]:
    """Return an inclusion-only pymongo projection that excludes ``_id``."""
    try:
        fields = PROJECTION_FIELDS[collection]
    except KeyError as exc:
        raise KeyError(f"Unknown collection: {collection}") from exc
    projection: dict[str, int] = {name: 1 for name in fields}
    projection["_id"] = 0
    return projection


def beam_projection_for(collection: str) -> dict[str, int]:
    """Return the allow-listed projection plus ``_id`` for Beam range tracking.

    ``ReadFromMongoDB`` claims each document by ``doc["_id"]`` before yielding
    it, so the projection must keep ``_id``. The read branch strips it before
    transforms see the document.
    """
    projection = projection_for(collection)
    projection["_id"] = 1
    return projection


def _strip_internal_id(document: dict) -> dict:
    """Drop Beam's range-tracking ``_id`` from a projected document."""
    if "_id" not in document:
        return document
    return {key: value for key, value in document.items() if key != "_id"}


def window_filter(
    collection: str,
    start: datetime,
    end: datetime,
    tenant_id: str | None = None,
) -> dict[str, Any]:
    """Build the bounded UTC window filter for a collection, plus optional tenant."""
    start_utc = ensure_utc(start)
    end_utc = ensure_utc(end)
    if collection == COLLECTION_ITEMUSAGES:
        result: dict[str, Any] = {"day": {"$gte": start_utc, "$lt": end_utc}}
    elif collection in EVENT_COLLECTIONS:
        result = {"createdAt": {"$gte": start_utc, "$lt": end_utc}}
    elif collection == COLLECTION_USAGECOVERAGES:
        result = {}
    else:
        raise KeyError(f"Unknown collection: {collection}")
    if tenant_id is not None and str(tenant_id) != "":
        result["tenantId"] = tenant_id
    return result


def resolve_client_params(
    config: CaptureConfig | None = None,
    override: dict | None = None,
) -> dict:
    params: dict = {}
    if config is not None and config.client_params:
        params.update(config.client_params)
    if override:
        params.update(override)
    return params


def run_preflight(
    config: CaptureConfig,
    *,
    client: Any | None = None,
    client_params: dict | None = None,
) -> PreflightResult:
    """Validate required collections and count filtered slices before Beam reads."""
    # Enforce required configuration (including the non-empty hash secret) before
    # constructing a client or touching MongoDB.
    validate_config(config)

    params = resolve_client_params(config, client_params)
    created_client = False
    if client is None:
        params.setdefault("serverSelectionTimeoutMS", DEFAULT_SERVER_SELECTION_TIMEOUT_MS)
        client = pymongo.MongoClient(config.mongo_uri, **params)
        created_client = True
    try:
        db = client[config.mongo_db]
        names = set(db.list_collection_names())
        missing = [name for name in REQUIRED_COLLECTIONS if name not in names]
        if missing:
            found = ", ".join(sorted(names)) if names else "<none>"
            raise PreflightError(
                "Missing required MongoDB collection(s) in database "
                f"{config.mongo_db!r}: {', '.join(missing)}. Found collections: {found}."
            )

        counts: dict[str, int] = {}
        for name in REQUIRED_COLLECTIONS:
            filt = window_filter(name, config.start, config.end, config.tenant_id)
            counts[name] = int(db[name].count_documents(filt))

        if COLLECTION_ITEMUSAGES in names:
            filt = window_filter(
                COLLECTION_ITEMUSAGES, config.start, config.end, config.tenant_id
            )
            counts[COLLECTION_ITEMUSAGES] = int(
                db[COLLECTION_ITEMUSAGES].count_documents(filt)
            )
        else:
            counts[COLLECTION_ITEMUSAGES] = 0

        coverage_rows: list[dict] = []
        if COLLECTION_USAGECOVERAGES in names:
            filt = window_filter(
                COLLECTION_USAGECOVERAGES, config.start, config.end, config.tenant_id
            )
            cursor = db[COLLECTION_USAGECOVERAGES].find(
                filt, projection_for(COLLECTION_USAGECOVERAGES)
            )
            coverage_rows = [dict(row) for row in cursor]
            counts[COLLECTION_USAGECOVERAGES] = len(coverage_rows)
        else:
            counts[COLLECTION_USAGECOVERAGES] = 0

        return PreflightResult(
            database=config.mongo_db,
            collections_present=names,
            counts=counts,
            usage_coverage_rows=coverage_rows,
        )
    finally:
        if created_client:
            client.close()


def make_mongo_read(
    config: CaptureConfig,
    collection: str,
    *,
    projection: dict | Sequence[str] | None = None,
    filter: dict | None = None,
    bucket_auto: bool | None = None,
    client_params: dict | None = None,
) -> ReadFromMongoDB:
    """Construct a configured ReadFromMongoDB transform for one collection."""
    read_projection = (
        projection if projection is not None else beam_projection_for(collection)
    )
    read_filter = (
        filter
        if filter is not None
        else window_filter(collection, config.start, config.end, config.tenant_id)
    )
    read_bucket_auto = config.mongo_bucket_auto if bucket_auto is None else bool(bucket_auto)
    params = resolve_client_params(config, client_params)
    return ReadFromMongoDB(
        uri=config.mongo_uri,
        db=config.mongo_db,
        coll=collection,
        filter=read_filter,
        projection=read_projection,
        extra_client_params=params,
        bucket_auto=read_bucket_auto,
    )


def read_branch(
    pipeline: beam.Pipeline,
    name: str,
    config: CaptureConfig,
    collection: str,
    *,
    has_rows: bool,
    projection: dict | Sequence[str] | None = None,
    filter: dict | None = None,
    bucket_auto: bool | None = None,
    client_params: dict | None = None,
) -> beam.pvalue.PCollection:
    """Read a filtered slice, or return an empty labeled branch when it has no rows.

    Beam's ReadFromMongoDB raises on empty collections/slices; preflight counts
    let us skip constructing the read entirely for empty slices.
    """
    if not has_rows:
        return pipeline | f"{name} (empty slice)" >> beam.Create([])
    transform = make_mongo_read(
        config,
        collection,
        projection=projection,
        filter=filter,
        bucket_auto=bucket_auto,
        client_params=client_params,
    )
    return (
        pipeline
        | name >> transform
        | f"{name} (drop internal _id)" >> beam.Map(_strip_internal_id)
    )


def collections_read_list(preflight: PreflightResult) -> Iterable[str]:
    return preflight.collections_read
