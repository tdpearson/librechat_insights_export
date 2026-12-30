# Tasks

## 1. Scaffolding and configuration

- [x] 1.1 Add `pytest` as a dev dependency with `uv` and create the `librechat_capture/` package modules (`config.py`, `hashing.py`, `sources.py`, `transforms.py`, `schemas.py`, `writer.py`, `pipeline.py`) plus `tests/`; verify `uv run pytest --version` and package imports succeed
- [x] 1.2 Implement `librechat_capture/config.py`: parse capture flags (`--mongo_uri`, `--mongo_db`, `--start`, `--end`, `--output_dir`, `--run_id`, `--hash_secret`, `--tenant_id`, `--mongo_bucket_auto`, `--parquet_codec`, `--latest_conversations_limit`) with env fallbacks, default 60-day UTC window, `parse_known_args` passthrough to Beam `PipelineOptions`, and fail-fast validation for missing required values with credential masking; verify with `tests/test_config.py` covering defaults, missing flags, and masked logging
- [x] 1.3 Replace the placeholder `main.py` with a CLI entry point that prints help and invokes the package; verify `uv run python main.py --help` lists every option from task 1.2 and that missing required config exits non-zero before connecting
- [x] 1.4 Add the CLI/configuration section to `README.md` (flags, env vars, read-only access, credentials not logged); verify the documented options match `uv run python main.py --help`

## 2. Schemas, Parquet writing, manifest, and atomic publish

- [x] 2.1 Define explicit PyArrow schemas and table definitions for all tables in `librechat_capture/schemas.py` (`activity_hourly`, `activity_daily`, `messages_daily`, `spend_daily`, `agent_usage_daily`, `quality_daily`, `item_usage_daily`, `tool_results_daily`, `tool_call_outcomes_daily`, `usage_coverage`, `top_users`, `gone_quiet_users`, `latest_conversations`); verify with a schema test asserting every table exists with the designed columns/types and that no schema includes forbidden PII/text fields
- [x] 2.2 Implement `librechat_capture/writer.py`: unique run directory with temp staging, `WriteToParquet` helper using the table schema and codec, zero-row Parquet writer via PyArrow, manifest generation (window, run/schema metadata, table row counts from Parquet metadata, skipped tables, notes, hash algorithm), atomic `os.replace` publish, refusal to overwrite an existing run directory, and temp-dir cleanup on failure; verify with tests using `TestPipeline` and a forced failure case asserting no final directory and no secret/URI in manifest
- [x] 2.3 Document the output directory layout, manifest fields, and table catalog in `README.md`; verify the documented tables match `schemas.py` and the manifest test output

## 3. MongoDB sources and preflight

- [x] 3.1 Implement `librechat_capture/sources.py`: canonical collection names, inclusion-only projections for `messages`, `conversations`, `users`, `transactions`, `itemusages`, and `usagecoverages`, UTC window filters (`createdAt` for event collections and `day` for `itemusages`) with optional `tenantId`, and pymongo preflight (`list_collection_names`, filtered counts, `usagecoverages` read, configurable client params); verify with unit tests for projection field allow-lists, filter construction, missing-required-collection error, and optional-collection detection
- [x] 3.2 Add a Beam read-branch helper that skips empty filtered slices (avoiding `ReadFromMongoDB`'s empty-collection error), applies `bucket_auto` and client params, and returns an empty labeled collection when a required slice has no rows; verify with unit tests that the helper does not construct a read for empty slices and forwards projection/filter/bucket_auto correctly

## 4. Core Insights metric transforms

- [x] 4.1 Implement `activity_hourly` and `activity_daily` transforms (message counts, user/assistant counts, distinct active users, distinct conversations, daily new users) with UTC bucketing and tenant columns; verify with synthetic-document tests including multi-tenant and boundary timestamp cases
- [x] 4.2 Implement `messages_daily` grouped by day, endpoint, model, sender type with counts and summed tokens, retaining null dimensions; verify with tests covering missing endpoint/model and null token counts
- [x] 4.3 Implement `spend_daily` from transactions grouped by day, model, context, token type with raw/token-value sums, USD conversion (`x 1e-6`), and token counters; verify with tests covering sign preservation and an empty-transactions case that produces no rows
- [x] 4.4 Implement `agent_usage_daily` by joining projected messages to conversations on `(tenant_id, conversationId)` via `CoGroupByKey` and aggregating conversations, messages, and distinct users per day/agent, retaining null `agent_id`; verify with tests for matched, missing-conversation, and no-agent cases
- [x] 4.5 Implement `quality_daily` from assistant messages (responses, errors, unfinished, feedback counts, JSON finish-reason counts); verify with tests for error/unfinished flags, both feedback ratings, and multiple finish reasons

## 5. People snapshots and privacy

- [x] 5.1 Implement `librechat_capture/hashing.py` with HMAC-SHA256 user keys (64-char lowercase hex) and enforce the required non-empty hash secret before any MongoDB read; verify with tests for stable keys across runs, different keys for different secrets, and no raw user ID, name, email, or secret appearing in outputs/manifest/logs
- [x] 5.2 Implement `top_users`, `gone_quiet_users` (last message in window reaching 28 days during `[start, end)`), and `latest_conversations` (ordered by latest message, capped by `--latest_conversations_limit`, no message text) using hashed user keys; verify with tests for the 28-day boundary, ordering/limit, hashed-only output, and null conversation metadata
- [x] 5.3 Document the privacy model (hashed keys, excluded fields, secret handling, cross-run linkability) in `README.md`; verify the documented claims match the schema allow-list and hashing tests

## 6. Usage stats tables (optional data)

- [x] 6.1 Implement `item_usage_daily` (kind/item/day uses, failed, distinct users) and `tool_results_daily` (tool/day calls, distinct users, failed/timeout/empty/unstarted/exit) from `itemusages`, dropping `actor` after aggregation, and skip-table signaling when collection is absent or empty; verify with tests for aggregation, distinct counting, actor non-leakage, and skip behavior
- [x] 6.2 Implement `tool_call_outcomes_daily` (split `kind='call'` `itemId` into agent/tool, aggregate miss/fault/doubt counters, handle empty agent) and `usage_coverage` snapshot from `usagecoverages`; verify with tests for itemId parsing, counter sums, and coverage mapping
- [x] 6.3 Add usage-stats table/coverage documentation and skip semantics to `README.md`; verify manifest tests for present/absent usage stats match the documented behavior

## 7. Pipeline assembly and integration checks

- [x] 7.1 Assemble the full pipeline in `librechat_capture/pipeline.py`: preflight, conditional read branches, all table transforms, staged Parquet writes, manifest, and atomic publish; wire it into `main.py`; verify with a `TestPipeline` end-to-end test over synthetic records for every required table plus an optional-usage-stats-skipped scenario
- [x] 7.2 Add an integration test gated on `LIBRECHAT_TEST_MONGO_URI` that seeds a temporary MongoDB database, runs the CLI end to end, and validates the manifest, row counts, and absence of forbidden fields; verify it skips cleanly when the env var is unset and passes when a MongoDB instance is available
- [x] 7.3 Review `README.md` end to end against the implemented CLI (`--help`), table schemas, manifest output, and privacy behavior; fix any drift and verify documented example commands are syntactically valid and consistent with tests
- [x] 7.4 Run the full test suite (`uv run pytest`) and verify all tests pass with no network/MongoDB requirement in the default run
- [x] 7.5 Verify live connectivity to the local Dockerized LibreChat MongoDB (MongoDB 8.0.20, `LibreChat` database, host port 27017 after port correction), run the full suite with `LIBRECHAT_TEST_MONGO_URI` set, and fix live-read gaps found (`ReadFromMongoDB` requires `_id` for range tracking: keep `_id` in the Beam projection and strip it before transforms; seed realistic ObjectId user IDs in the integration fixture)
