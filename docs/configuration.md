# Configuration

Run the pipeline through `main.py`. Command-line flags take precedence over
their environment-variable fallbacks. Remaining arguments are passed through to
Apache Beam `PipelineOptions` (for example `--runner` and DirectRunner options).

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
| `--mongo_bucket_auto` | `LIBRECHAT_CAPTURE_MONGO_BUCKET_AUTO` (`true`/`1`/`yes`/`on`) | off | Use MongoDB `$bucketAuto` splitting instead of `splitVector` (recommended for Atlas and selective windows). |
| `--parquet_codec` | `LIBRECHAT_CAPTURE_PARQUET_CODEC` | `snappy` | Parquet compression: `none`, `snappy`, `gzip`, `brotli`, `zstd`, or `lz4`. |
| `--latest_conversations_limit` | `LIBRECHAT_CAPTURE_LATEST_CONVERSATIONS_LIMIT` | `100` | Maximum `latest_conversations` rows per tenant. |

For runnable examples, see the [quick start](../README.md#quick-start) and
`uv run python main.py --help`.

## Validation, read-only access, and credential handling

- Missing required values (`--mongo_uri`, `--mongo_db`, `--output_dir`,
  `--hash_secret`) or invalid windows, run IDs, codecs, or limits fail fast with
  a configuration error before any MongoDB connection is opened.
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

See the [privacy model](privacy.md) for how user identifiers and sensitive fields
are handled.
