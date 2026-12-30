# LibreChat Admin Insights Capture

An Apache Beam pipeline that reads a LibreChat MongoDB database (read-only) and
writes a privacy-preserving, window-scoped Parquet snapshot of Admin Insights
metrics plus a `manifest.json` describing the run.

## Configuration and CLI

Run the pipeline through `main.py` (with `LIBRECHAT_MONGO_URI` and
`LIBRECHAT_CAPTURE_HASH_SECRET` set in the environment):

```bash
uv run python main.py \
  --mongo_db librechat \
  --output_dir ./captures \
  --runner=DirectRunner
```

All capture flags have environment-variable fallbacks. Remaining arguments are
passed through to Apache Beam `PipelineOptions` (for example `--runner` and
DirectRunner options).

| Flag | Environment variable | Default | Description |
|---|---|---|---|
| `--mongo_uri` | `LIBRECHAT_MONGO_URI` | required | MongoDB connection URI. Use a read-only account. |
| `--mongo_db` | `LIBRECHAT_MONGO_DB` | required | LibreChat MongoDB database name. |
| `--start` | `LIBRECHAT_CAPTURE_START` | 60 days before window end | Inclusive UTC window start (ISO-8601). |
| `--end` | `LIBRECHAT_CAPTURE_END` | run start (UTC now) | Exclusive UTC window end (ISO-8601). |
| `--output_dir` | `LIBRECHAT_CAPTURE_OUTPUT_DIR` | required | Directory containing `<run_id>/` snapshot directories. |
| `--run_id` | `LIBRECHAT_CAPTURE_RUN_ID` | UTC `YYYYMMDDTHHMMSSZ` | Path-safe snapshot directory name. Existing run directories are never overwritten. |
| `--hash_secret` | `LIBRECHAT_CAPTURE_HASH_SECRET` | required | Non-empty secret for HMAC-SHA256 user keys. Prefer the environment variable. |
| `--tenant_id` | `LIBRECHAT_CAPTURE_TENANT_ID` | all tenants | Optional tenant filter applied to every read. |
| `--mongo_bucket_auto` | `LIBRECHAT_CAPTURE_MONGO_BUCKET_AUTO` (`true`/`1`) | off | Use MongoDB `$bucketAuto` splitting instead of `splitVector` (recommended for Atlas and selective windows). |
| `--parquet_codec` | `LIBRECHAT_CAPTURE_PARQUET_CODEC` | `snappy` | Parquet compression: `none`, `snappy`, `gzip`, `brotli`, `zstd`, or `lz4`. |
| `--latest_conversations_limit` | `LIBRECHAT_CAPTURE_LATEST_CONVERSATIONS_LIMIT` | `100` | Maximum `latest_conversations` rows per tenant. |

Example using environment variables for secrets:

```bash
export LIBRECHAT_MONGO_URI='mongodb+srv://readonly:password@cluster.example.net/librechat'
export LIBRECHAT_CAPTURE_HASH_SECRET='a-long-random-secret'
uv run python main.py \
  --mongo_db librechat \
  --output_dir ./captures \
  --start 2026-01-01T00:00:00Z \
  --end 2026-03-01T00:00:00Z
```

### Validation, read-only access, and credential handling

- Missing required values (`--mongo_uri`, `--mongo_db`, `--output_dir`,
  `--hash_secret`) or invalid windows/codecs/limits fail fast with a
  configuration error before any MongoDB connection is opened.
- The pipeline only reads collections. It never inserts, updates, deletes, or
  creates indexes; use a MongoDB user with read-only privileges.
- Neither connection URI credentials nor the hash secret are written to the
  manifest, Parquet tables, or logs. When configuration is logged, the URI is
  logged only in masked form with userinfo replaced (for example
  `mongodb://***@host/db`), and the secret is logged as `<redacted>`.
- Beam reads use pymongo/Beam defaults (preflight uses a short 5-second server
  selection timeout by default); selective windows and MongoDB Atlas
  deployments should enable `--mongo_bucket_auto` because Beam's default
  `splitVector` splitting ignores custom filters.

## Output layout and manifest

Each run is staged in a sibling temporary directory
(`<output_dir>/.tmp-<run_id>-<pid>/`, with a numeric suffix if that name is
already in use) and published atomically with `os.replace` only after every
table and the manifest are complete:

```
<output_dir>/
  <run_id>/
    manifest.json
    activity_hourly/part-*.parquet
    activity_daily/part-*.parquet
    messages_daily/part-*.parquet
    spend_daily/part-*.parquet
    agent_usage_daily/part-*.parquet
    quality_daily/part-*.parquet
    top_users/part-*.parquet
    gone_quiet_users/part-*.parquet
    latest_conversations/part-*.parquet
    item_usage_daily/part-*.parquet          # only when usage stats exist
    tool_results_daily/part-*.parquet        # only when usage stats exist
    tool_call_outcomes_daily/part-*.parquet  # only when usage stats exist
    usage_coverage/part-*.parquet            # only when usage coverage exists
```

- An existing `<output_dir>/<run_id>/` is never overwritten; choose a new
  `--run_id` or `--output_dir`.
- Non-skipped tables always contain at least one Parquet file with the explicit
  table schema, including tables with zero rows (written as a zero-row file via
  PyArrow).
- Skipped optional tables have no directory. On any failure the staging
  directory is removed and no final run directory is published.
- Atomic rename assumes a local/POSIX filesystem where the staging directory
  and final directory share a filesystem. Remote object stores would require
  different publish semantics.

`manifest.json` fields:

| Field | Meaning |
|---|---|
| `schema_version` | Snapshot format version (`1.0`). |
| `run_id` | Run directory name. |
| `generated_at` | UTC timestamp when the manifest was built. |
| `window.start`, `window.end` | Inclusive start and exclusive end of the captured UTC window. |
| `source.database` | MongoDB database name (no URI or credentials). |
| `source.collections_read` | Collections from which data was read in this run. |
| `source.optional_collections_present` | Mapping of optional collections (`itemusages`, `usagecoverages`) to presence booleans. |
| `tables` | One entry per table in catalog order: `{name, row_count, skipped, reason}`. Row counts come from staged Parquet metadata. Skipped tables report `row_count: 0` and a reason. |
| `notes` | Human-readable notes about empty/absent data (for example spend unavailable or usage stats skipped). |
| `hash_algorithm` | `HMAC-SHA256` (secret is never recorded). |

## Table catalog

All timestamps are UTC `timestamp[us, tz=UTC]`; `day` columns are `date32`;
counts are `int64`; monetary/token-value sums are `float64`; `tenant_id` is
nullable on every table.

| Table | Columns |
|---|---|
| `activity_hourly` | `tenant_id`, `bucket_start_utc`, `messages`, `user_messages`, `assistant_messages`, `active_users`, `conversations` |
| `activity_daily` | `tenant_id`, `day`, `messages`, `user_messages`, `assistant_messages`, `active_users`, `conversations`, `new_users` |
| `messages_daily` | `tenant_id`, `day`, `endpoint`, `model`, `is_created_by_user`, `message_count`, `token_count` |
| `spend_daily` | `tenant_id`, `day`, `model`, `context`, `token_type`, `raw_amount_sum`, `token_value_sum`, `spend_usd`, `input_tokens`, `write_tokens`, `read_tokens` |
| `agent_usage_daily` | `tenant_id`, `day`, `agent_id`, `conversations`, `messages`, `active_users` |
| `quality_daily` | `tenant_id`, `day`, `endpoint`, `model`, `responses`, `errors`, `unfinished`, `thumbs_up`, `thumbs_down`, `feedback_total`, `finish_reasons_json` |
| `item_usage_daily` | `tenant_id`, `day`, `kind`, `item_id`, `uses`, `failed`, `active_users` |
| `tool_results_daily` | `tenant_id`, `day`, `tool_id`, `calls`, `active_users`, `failed`, `timeout`, `empty`, `unstarted`, `exit` |
| `tool_call_outcomes_daily` | `tenant_id`, `day`, `agent_id`, `tool_id`, `calls`, `failed`, `timeout`, `empty`, `unstarted`, `exit`, `auth`, `denied`, `rate`, `network`, `input`, `busy`, `space`, `other`, `rated`, `cut_off`, `nothing_relevant`, `wrong_target` |
| `usage_coverage` | `tenant_id`, `since`, `tools_since`, `calls_since`, `retention_days` |
| `top_users` | `tenant_id`, `user_key`, `messages`, `conversations` |
| `gone_quiet_users` | `tenant_id`, `user_key`, `last_message_at_utc` |
| `latest_conversations` | `tenant_id`, `conversation_id`, `user_key`, `created_at_utc`, `updated_at_utc`, `last_message_at_utc`, `message_count`, `token_count`, `is_temporary` |

Metric notes:

- `activity_hourly` and `activity_daily` count messages, user messages
  (`isCreatedByUser` true), assistant messages, distinct active users with
  non-empty message `user`, and distinct conversations with non-empty
  `conversationId` per UTC hour/day. `activity_daily.new_users` counts user
  accounts whose `createdAt` falls on that UTC day and can create a daily row
  even when no messages occurred that day.
- `messages_daily` and `agent_usage_daily` retain missing dimensions as null
  (`endpoint`/`model`, and `agent_id` when the conversation is missing or has no
  agent).
- `spend_daily.spend_usd` is `token_value_sum * 1e-6` (1,000,000 token credits
  = $1). Source sign convention is preserved (`raw_amount_sum`,
  `token_value_sum`, `spend_usd` can be negative for usage entries and positive
  for credits); `token_type` distinguishes them. When there are no transactions
  in the window, `spend_daily` is a zero-row schemaful table and `notes` records
  that spend data was unavailable.
- `quality_daily` counts assistant messages only (user messages are excluded);
  `responses` is the assistant response count, `thumbs_up`/`thumbs_down`
  count feedback ratings, `feedback_total` counts rated or tagged feedback, and
  `finish_reasons_json` is a JSON object mapping provider finish reasons to
  counts (for example `{"length":1,"stop":12}`).
- `top_users` reports message and distinct-conversation counts per hashed user
  key for users with messages in the window.
- `gone_quiet_users` reports users whose latest message within the window has
  `last_message_at_utc + 28 days` inside `[window.start, window.end)` (the end
  is exclusive); it reports the hashed key and last message timestamp only.
- `latest_conversations` covers conversations with messages in the window,
  ordered by `last_message_at_utc` descending and capped per tenant by
  `--latest_conversations_limit`; it omits message text and reports null
  conversation metadata when the conversation document is missing.

## Privacy model

- **Hashed user keys.** User identity is exported only as `user_key`, the
  lowercase 64-character hex HMAC-SHA256 of the stringified user identifier
  keyed with the required `--hash_secret`/`LIBRECHAT_CAPTURE_HASH_SECRET`
  (`librechat_capture/hashing.py`). The same secret produces the same key for
  the same user across runs and across tenants (tenant is a separate column);
  a different secret produces a different key.
- **Excluded fields.** MongoDB reads use inclusion-only projections
  (`librechat_capture/sources.py`) that never request message text or content,
  conversation titles or message refs, attachments/files, user names, emails,
  passwords, message metadata, or tool input/output content. Tables contain no
  such columns and the manifest contains no such content. The raw `user` field
  from messages is read only into memory to compute the HMAC key before
  shuffles/output; the `itemusages.actor` field is used only to count distinct
  users and is dropped before any table row is emitted. (The `input` column in
  `tool_call_outcomes_daily` is a numeric outcome counter, not tool input.)
  Beam reads retain `_id` briefly because `ReadFromMongoDB` uses it for range
  tracking; it is stripped immediately after the read and never reaches
  transforms or output.
- **Secret handling.** A missing or blank hash secret fails validation before
  any MongoDB connection is opened. The secret is never written to Parquet
  tables or `manifest.json`, is logged only as `<redacted>`, and connection URI
  credentials are masked in logs (for example `mongodb://***@host/db`). The
  manifest records only the algorithm name (`hash_algorithm: HMAC-SHA256`), the
  database name, and collection names.
- **Cross-run linkability.** Hashed keys are pseudonymous, not anonymous: using
  the same secret links the same user across captures, which is intentional for
  trend analysis. Rotating the secret breaks cross-run joins. Protect the
  secret accordingly; if it leaks, keys can be confirmed by hashing candidate
  user identifiers.
- **No write access required.** The pipeline only reads from MongoDB; grant the
  configured account read-only privileges.

## Usage stats tables and skip semantics

LibreChat only populates `itemusages` and `usagecoverages` when usage stats are
enabled (`interface.usageStats`), and `itemusages` is subject to TTL/retention.
The capture therefore treats these four tables as optional:

- `item_usage_daily`: emitted when `itemusages` exists with rows in the window
  whose `day` falls in `[start, end)`. Rows with `kind` other than `tool`/`call`
  are grouped by tenant, day, `kind`, and `itemId`, summing `uses` and `failed`
  and counting distinct actors with `uses > 0` as `active_users`. The transient
  `actor` value is dropped after counting and never appears in output.
- `tool_results_daily`: emitted under the same `itemusages` availability, from
  `kind = 'tool'` rows grouped by tenant, day, and tool `itemId` (`tool_id`).
  Reports summed `calls` (`uses`), distinct `active_users` with `uses > 0`, and
  summed `failed`, `timeout`, `empty`, `unstarted`, and `exit` counters.
- `tool_call_outcomes_daily`: emitted under the same `itemusages` availability,
  from `kind = 'call'` rows. `itemId` (`<agentId>/<tool>`) is split on the first
  `/` into `agent_id` and `tool_id`; an empty or missing agent becomes null, and
  an id without `/` becomes a null agent with the whole id as the tool. Reports
  summed `calls` (`uses`) plus all outcome counters (`failed`, `timeout`,
  `empty`, `unstarted`, `exit`, `auth`, `denied`, `rate`, `network`, `input`,
  `busy`, `space`, `other`, `rated`, `cut_off`, `nothing_relevant`,
  `wrong_target`) — covering misses, faults, and doubt classifications.
- `usage_coverage`: emitted when `usagecoverages` exists with at least one
  record (after optional tenant filtering). Maps `tenantId` -> `tenant_id`,
  `since` -> `since`, `tools` -> `tools_since`, `calls` -> `calls_since`, and
  `retentionDays` -> `retention_days`. It is a point-in-time snapshot exposing
  collection start dates and retention, not a guarantee of historical
  completeness.

Skip behavior recorded in the manifest:

| Condition | Behavior |
|---|---|
| `itemusages` collection absent | `item_usage_daily`, `tool_results_daily`, and `tool_call_outcomes_daily` have no directory; manifest entries have `skipped: true`, `row_count: 0`, and reason `itemusages collection absent`; `notes` explains the omission. |
| `itemusages` present but zero rows in the `day` window | Same three tables are skipped with reason `itemusages has no rows in window`. |
| `itemusages` present with rows in window | All three tables are emitted (even if a particular `kind` has no rows, the table exists with a schemaful zero-row Parquet file). |
| `usagecoverages` collection absent | `usage_coverage` skipped with reason `usagecoverages collection absent`. |
| `usagecoverages` present but no records | `usage_coverage` skipped with reason `usagecoverages has no records`. |
| `usagecoverages` present with records | `usage_coverage` emitted and mapped as above. |

`manifest.json` also records `source.optional_collections_present` for
`itemusages` and `usagecoverages` (collection existence, independent of whether
the filtered slice had rows). Capture is point-in-time; TTL deletion or turning
usage stats on later limits what is available.

## Tests

Run the default unit and pipeline test suite (no MongoDB or network required):

```bash
uv run pytest
```

MongoDB integration coverage is gated on `LIBRECHAT_TEST_MONGO_URI`. When set,
the test seeds a temporary database, runs `main.py` end to end, validates the
manifest, table row counts, privacy exclusions, and optional-table skip
behavior, then drops the database. Without the variable, the integration test
is skipped cleanly:

```bash
LIBRECHAT_TEST_MONGO_URI='mongodb://localhost:27017' uv run pytest tests/test_integration_mongo.py
```
