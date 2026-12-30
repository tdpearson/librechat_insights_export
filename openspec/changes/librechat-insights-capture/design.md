# Design

## Context

See `proposal.md` for motivation and `specs/librechat-insights-capture/spec.md` for the behavior contract. Current repository state and constraints that shape the approach:

- `main.py` is a placeholder: `ReadFromMongoDB` with empty URI/db/coll and a no-op map. `pyproject.toml` depends only on `apache-beam>=2.77.0` (Python 3.14 venv). `pymongo 4.18.3` and `pyarrow 25.0.1` are already installed with Beam; `beam.io.mongodbio` and `beam.io.parquetio` exist.
- `ReadFromMongoDB(uri, db, coll, filter, projection, extra_client_params, bucket_auto)` reads documents with `find(filter merged with _id range).sort({_id: 1})`. It has two important behaviors: splits use `splitVector` (default, ignores the custom filter) or `$bucketAuto` (`bucket_auto=True`, respects filter, needed on Atlas); and it raises `ValueError("Empty Mongodb collection")` when a collection (or filtered slice) is empty because `_get_head_document_id` fails.
- LibreChat collections and fields (verified against upstream `packages/data-schemas` schemas):
  - `messages`: `messageId`, `conversationId`, `user` (string), `model`, `endpoint`, `isCreatedByUser`, `tokenCount`, `error`, `unfinished`, `finish_reason`, `feedback.rating/tag`, `isTemporary`, `createdAt`, `updatedAt`, `tenantId`, plus large/unneeded fields (`text`, `content`, `attachments`, `files`, `metadata`).
  - `conversations`: `conversationId`, `user`, `agent_id`, `isTemporary`, `createdAt`, `updatedAt`, `tenantId`, plus large/unneeded `messages` (refs), `title`.
  - `users`: `_id`, `createdAt`, `tenantId`, plus PII (`name`, `email`, ...).
  - `transactions`: `user` (ObjectId), `conversationId`, `tokenType` (`prompt|completion|credits`), `model`, `context`, `rawAmount`, `tokenValue`, `inputTokens`, `writeTokens`, `readTokens`, `createdAt`, `tenantId`. Token credits: 1,000,000 credits = $1 (`tokenValue * 1e-6`).
  - `itemusages` (model `ItemUsage`): `tenantId`, `kind` (`skill|prompt|mcp|agent|tool|call`), `itemId` (for `call`, `"<agentId>/<tool>"`), `day` (UTC midnight), `actor` (LibreChat keyed hash, empty for `call` rows), `uses`, `failed`, `timeout`, `empty`, `unstarted`, `exit`, `auth`, `denied`, `rate`, `network`, `input`, `busy`, `space`, `other`, `rated`, `cut_off`, `nothing_relevant`, `wrong_target`, `lastUsed`, `expiresAt`. TTL index; only populated when `interface.usageStats: true`.
  - `usagecoverages` (model `UsageCoverage`): `tenantId`, `since`, `tools`, `calls`, `retentionDays`.
- Live verification against the local Dockerized LibreChat MongoDB (MongoDB 8.0.20, `LibreChat` database, host port 27017) confirmed all required and optional collection names exist. Beam's `ReadFromMongoDB` range tracker requires `_id` in each projected document, so Beam read projections retain `_id` and the read branch strips it before transforms; pymongo preflight reads still exclude `_id`. Collection names for other deployments are checked against `list_collection_names()` at runtime.

## Goals / Non-Goals

**Goals:**
- A single parameterized Beam pipeline that reads a bounded UTC window and writes the Admin Insights Parquet dataset defined in the spec, plus manifest.
- Privacy by construction: projections exclude PII/text, user identifiers are HMAC-SHA256 hashed, transient LibreChat actor hashes are aggregated away before output.
- Predictable behavior with optional/empty collections and reproducible output layout for downstream SQL/analytics engines.
- Testable transforms decoupled from MongoDB I/O.

**Non-Goals:**
- Reproducing the Insights UI, its access-control model, or browser-timezone bucketing (export is UTC; consumers bucket locally).
- Serving queries or writing to PostgreSQL/MongoDB (sink is Parquet only).
- Streaming/continuous capture, incremental state, or backfilling usage stats before LibreChat recorded them.
- Computing the "What to fix" grouping itself (export provides the underlying per-agent/tool outcome counts).
- Exporting message text, tool input/output, names, emails, or raw user IDs.
- Modifying the LibreChat application or database.

## Decisions

### 1. Module layout and CLI

Replace `main.py` with a thin CLI over a small package:

```
main.py                     # argparse + PipelineOptions, invokes package
librechat_capture/
  config.py                 # options, env fallbacks, validation, fail-fast errors
  hashing.py                # HMAC-SHA256 user-key helper
  sources.py                # collection names, projections, window filters, preflight checks
  transforms.py             # Beam DoFns/combiners per metric family
  schemas.py                # PyArrow schemas + table definitions
  writer.py                 # Parquet table writing, manifest, atomic publish
  pipeline.py               # graph assembly (reads -> transforms -> writes)
tests/                      # unit + pipeline tests
```

- Options: `--mongo_uri` (or `LIBRECHAT_MONGO_URI`), `--mongo_db`, `--start`, `--end` (ISO-8601 UTC; default 60 days ending at run start), `--output_dir`, `--run_id` (optional), `--hash_secret` (or `LIBRECHAT_CAPTURE_HASH_SECRET`), `--tenant_id` (optional filter), `--mongo_bucket_auto`, `--parquet_codec` (default `snappy`), `--latest_conversations_limit` (default `100`). Parse capture flags with `argparse.parse_known_args`; pass remaining args to `PipelineOptions` (runner/direct flags). Reject secrets on the command line? Accepting `--hash_secret` is convenient but env is preferred; mask both in logs.
- Rationale: argparse avoids new deps; separating config from pipeline keeps validation testable.
- Alternative: Beam custom `PipelineOptions` for every flag — couples capture config to Beam arg parsing and complicates testing.

### 2. Collection reads and empty-collection handling

- Preflight with a short-lived `pymongo.MongoClient` (read concern/read preference defaults, `serverSelectionTimeoutMS` from client params):
  1. `list_collection_names()` — verify required collections (`messages`, `conversations`, `users`, `transactions`); fail with an actionable message if a required one is missing. Check optional collections (`itemusages`, `usagecoverages`).
  2. For each collection, count documents matching the window filter (`limit` or `count_documents`) to detect empty slices and decide whether to emit an empty table or skip an optional table.
  3. Read `usagecoverages` snapshot directly via pymongo (small) or via Beam; it is one row per tenant.
- Read branches use `ReadFromMongoDB(uri, db, coll, filter=window_filter, projection=..., bucket_auto=flag, extra_client_params={...})` only when the filtered slice is non-empty (avoids the `ValueError` on empty collections). Projections are **inclusion-only** lists (or dicts) and never include `text`, `content`, `title`, `attachments`, `email`, `name`, `result`, or user display fields. Beam read projections include `_id` because `ReadFromMongoDB` requires it for range tracking; the read branch strips `_id` immediately before transforms, and preflight pymongo reads exclude it.
- Window filter: `{"createdAt": {"$gte": start, "$lt": end}}` plus optional `{"tenantId": tenant}`; `itemusages` filters on `day` instead of `createdAt`.
- Splitting: default `bucket_auto=False` (matches Beam default); document/`--mongo_bucket_auto` recommended for MongoDB Atlas, filtered selective windows, and large collections because `splitVector` split keys ignore the filter. Each Beam bundle opens its own MongoClient; keep bundle count reasonable.
- Alternative: raw `pymongo` aggregation inside a DoFn — would push more work to Mongo and lose Beam's bundle parallelism/retry model; not chosen. `ReadFromMongoDB` keeps the pipeline portable across runners.

### 3. Table schemas (PyArrow, explicit)

All timestamps are `timestamp[us, tz=UTC]`; day columns are `date32`; dimension strings nullable where source can be missing; counts `int64`; monetary/token-value sums `float64`. `tenant_id` is `string` (nullable) on every table.

| Table | Grain / columns |
|---|---|
| `activity_hourly` | `tenant_id`, `bucket_start_utc`; `messages`, `user_messages`, `assistant_messages`, `active_users`, `conversations` |
| `activity_daily` | same as hourly with `day`, plus `new_users` |
| `messages_daily` | `tenant_id`, `day`, `endpoint` (nullable), `model` (nullable), `is_created_by_user`; `message_count`, `token_count` |
| `spend_daily` | `tenant_id`, `day`, `model`, `context`, `token_type`; `raw_amount_sum`, `token_value_sum`, `spend_usd`, `input_tokens`, `write_tokens`, `read_tokens` |
| `agent_usage_daily` | `tenant_id`, `day`, `agent_id` (nullable); `conversations`, `messages`, `active_users` |
| `quality_daily` | `tenant_id`, `day`, `endpoint`, `model`; `responses`, `errors`, `unfinished`, `thumbs_up`, `thumbs_down`, `feedback_total`, `finish_reasons_json` (JSON object of reason->count) |
| `item_usage_daily` | `tenant_id`, `day`, `kind`, `item_id`; `uses`, `failed`, `active_users` |
| `tool_results_daily` | `tenant_id`, `day`, `tool_id`; `calls`, `active_users`, `failed`, `timeout`, `empty`, `unstarted`, `exit` |
| `tool_call_outcomes_daily` | `tenant_id`, `day`, `agent_id`, `tool_id`; `calls`, `failed`, `timeout`, `empty`, `unstarted`, `exit`, `auth`, `denied`, `rate`, `network`, `input`, `busy`, `space`, `other`, `rated`, `cut_off`, `nothing_relevant`, `wrong_target` |
| `usage_coverage` | `tenant_id`, `since`, `tools_since`, `calls_since`, `retention_days` |
| `top_users` | `tenant_id`, `user_key`; `messages`, `conversations` |
| `gone_quiet_users` | `tenant_id`, `user_key`; `last_message_at_utc` |
| `latest_conversations` | `tenant_id`, `conversation_id`, `user_key`; `created_at_utc`, `updated_at_utc`, `last_message_at_utc`, `message_count`, `token_count`, `is_temporary` |

- `finish_reasons` is stored as a JSON string because provider finish reasons are open-ended; a map/struct would complicate Beam/PyArrow interoperability.
- `spend_daily` preserves source sign convention in `raw_amount_sum`/`token_value_sum`/`spend_usd` (usage entries are stored as negative values; `creds` grants positive) and exposes `token_type` so consumers can derive positive spend.
- `latest_conversations` is ordered by `last_message_at_utc` descending and capped at `--latest_conversations_limit` (default 100); it intentionally omits the first message text.

### 4. Metric computation in Beam

All aggregations are keyed transforms followed by combines; no raw message text is ever in memory.

- **Activity**: project `messages` fields (`_id` implicit, `user`, `conversationId`, `isCreatedByUser`, `createdAt`, `tenantId`, `model`, `endpoint`, `tokenCount`, `error`, `unfinished`, `finish_reason`, `feedback`). Emit `(tenant_id, bucket)` → counts; distinct users/conversations by keying `(tenant_id, bucket, user|conversationId)` and counting distinct keys after dedupe (`Distinct` per composite key then re-key by bucket). `users` read (`createdAt`, `tenantId` only) produces `new_users` per day. Hourly and daily branches share the projected `messages` collection (cache or reload with separate keyings). For a 60-day window hourly rows are tiny (≤ 60×24 per tenant).
- **Messages by endpoint/model**: key `(tenant_id, day, endpoint, model, is_created_by_user)`; sum count and `tokenCount` (null-safe sum).
- **Spend**: read `transactions` projected fields; key `(tenant_id, day, model, context, token_type)`; sum `rawAmount`, `tokenValue`, `inputTokens`, `writeTokens`, `readTokens`; `spend_usd = token_value_sum * 1e-6`.
- **Agent usage**: join `messages` (projected) with `conversations` (`conversationId`, `agent_id`, `tenantId`, `createdAt`, `updatedAt`, `isTemporary`) via `CoGroupByKey` on `(tenant_id, conversationId)`. Messages whose conversation is missing or has no `agent_id` get null agent. Compute per `(tenant_id, day, agent_id)`: distinct conversations, message count, distinct users. (Conversation records are not counted as activity unless they have messages in range, matching Insights.)
- **Quality**: from the same projected `messages`; key `(tenant_id, day, endpoint, model)`; assistant messages (`isCreatedByUser == false`) count as responses; errors (`error == true`), unfinished, feedback ratings (`thumbsUp`/`thumbsDown`), feedback total, and finish-reason counters serialized to JSON.
- **People**: `top_users` keyed by `(tenant_id, hash(user))` over window messages: message count and distinct `conversationId` count. `gone_quiet_users`: key by `(tenant_id, hash(user))`, compute max `createdAt` within window; include when `last_message_at + 28 days` falls in `[start, end)`; emit hashed key + timestamp. `latest_conversations`: key conversations (which have messages in window) by conversationId, aggregate message count/token count/max message timestamp from messages, order/limit per tenant and emit metadata. All three drop raw user IDs before output and use `hashing.user_key(secret, tenant_id?, user_id)`.
- **Usage stats** (only if `itemusages` exists and has rows in `[start, end)` on `day`):
  - Group `kind != 'tool' && kind != 'call'` rows by `(tenant_id, day, kind, itemId)`: sum `uses`, `failed`; distinct users = count of rows with `uses > 0` grouped by `(tenant_id, day, kind, itemId)` (each row is already one per actor/day/item; do not export `actor`).
  - `tool_results_daily`: `kind == 'tool'` grouped by `(tenant_id, day, itemId)` (tool id), summing `uses` as calls and outcome counters; `active_users` = distinct actors with uses > 0. Do not emit `actor`.
  - `tool_call_outcomes_daily`: `kind == 'call'`, split `itemId` on first `/` into `agent_id` (may be empty → null) and `tool_id`; aggregate counters.
  - `usage_coverage` from `usagecoverages` (pymongo read in preflight) written as a small Beam `Create` PCollection; `windows` map is omitted (or JSON-string column if needed; spec lists start dates and retention only).
- **Hashing**: `HMAC-SHA256(key=secret_bytes, msg=utf8(user_id))` lowercase hex (64 chars). User id normalization: `str(value)` (messages/conversations store strings; ObjectIds stringified when ever needed). The same secret yields stable keys across runs/tenants; include `hash_algorithm` in manifest, never the secret or a reversible fingerprint.
- Alternatives considered: `ApproximateUnique` (HyperLogLog) for distinct counts — rejected for parity with Insights' exact counts; exact distinct via dedupe/key-count shuffles is acceptable at chat-deployment scale, and grouping keys stay small. Computing item usage from `messages`/`toolcalls` — rejected because tool endings/faults and opt-in semantics only exist in `itemusages`.

### 5. Output writing, manifest, and atomic publish

- Output root `--output_dir`; each run writes into `<output_dir>/<run_id>/` where `run_id` defaults to UTC `YYYYMMDDTHHMMSSZ`; refuse if the final directory already exists.
- Write to a sibling temp directory `<output_dir>/.tmp-<run_id>-<pid>/`. Each non-skipped table is written into its own subdirectory `<table>/` via `WriteToParquet(file_path_prefix=f"{tmp}/{table}/part", schema=arrow_schema, file_name_suffix=".parquet", codec=...)`. Use `num_shards=1` for deterministic small snapshots or leave runner-configurable; tests use `TestPipeline`/DirectRunner and assert table presence/content rather than shard names.
- Empty required tables must still exist with schema: after the Beam run, `writer.finalize` checks each table directory and, if no file was produced (e.g., zero rows), writes a single zero-row Parquet file with PyArrow using the table's schema. (Beam's `WriteToParquet` emits no file for an empty PCollection.)
- `manifest.json` is written last: `schema_version`, `run_id`, `generated_at`, `window {start,end}`, `source {database, collections_read, optional_collections_present}`, `tables [{name, row_count, skipped, reason}]`, `notes[]` (e.g., transactions empty, usage stats absent), `hash_algorithm`. Row counts read from Parquet metadata with PyArrow.
- Atomic publish: after all tables and manifest are in the temp dir, `os.replace(tmp, final)` (same filesystem). On any exception, remove the temp dir and leave no final directory. On non-local filesystems where rename is not atomic, document that limitation; local/posix is the primary target.
- Alternative: writing directly to final path — rejected because partial runs would be indistinguishable from complete captures.

### 6. Testing strategy

- Unit tests (pure Python): config validation/fail-fast, window parsing/defaulting, HMAC stability and non-leakage, projections contain no PII fields, UTC bucketing, metric reducers (activity/quality/spend/people/gone-quiet), `call` itemId splitting, manifest/atomic publish (including failure cleanup and empty-table writer).
- Beam pipeline tests: build transforms with `TestPipeline` over synthetic projected dicts and assert output rows per table; avoid requiring MongoDB in the default test suite.
- Optional integration test gated by env (`LIBRECHAT_TEST_MONGO_URI`): run preflight + full pipeline against a seeded MongoDB database when available; skip otherwise.
- Test dependency `pytest` added via `uv` dev group. No new runtime dependencies (`apache-beam`, `pymongo`, `pyarrow` already present).

### 7. Risks / Trade-offs

- **Empty filtered collections break `ReadFromMongoDB`** → preflight count check prevents construction; empty tables written with schema via PyArrow.
- **`splitVector` ignores custom filters and can create many bundles/slow splits** → `--mongo_bucket_auto` (use on Atlas/selective windows); bound window, project only needed fields, run off-peak.
- **Exact distinct shuffles on large message/usage collections** → pre-aggregate per bucket and keep key cardinality low; accept shuffle cost for parity; revisit approximate distinct if scale demands.
- **TTL/deletion and opt-in usage stats mean captures are point-in-time/partial** → manifest notes and `usage_coverage` expose collection coverage; no claim of historical completeness.
- **Schema drift across LibreChat versions / collection renames** → preflight verifies `list_collection_names()`; missing optional data skips tables + manifest note; missing fields become null dimensions; integration verification against the target deployment before relying on results.
- **Pseudonymous hashed user keys are still linkable across runs if the secret leaks** → require secret via env, keep out of logs/manifest/output; rotate secret at cost of broken cross-run joins.
- **Parquet shards/row counts and non-local filesystems** → manifest derived from actual files; atomic rename documented for local/posix; remote object stores need staging/copy semantics in a future change.
- **Python 3.14 / Beam 2.77 runtime quirks** → default to DirectRunner locally; verify `mongodbio`/`parquetio` imports in CI/tests.

## Migration Plan

- No persisted data or public API exists; `main.py` placeholder is replaced by the CLI. Rollback is reverting the change; output directories are new and disposable. README updated with usage, CLI flags, table catalog, and privacy notes.

## Open Questions

- Actual collection names and LibreChat version on non-local target deployments (local latest LibreChat stack verified with all required/optional collections present; runtime preflight will surface mismatches elsewhere; no spec impact).
- Whether `interface.usageStats` is enabled and populated there (local collections are present but empty; handled by skip + manifest note).
