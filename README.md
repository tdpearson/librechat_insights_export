# LibreChat Admin Insights Capture

An Apache Beam pipeline that reads a LibreChat MongoDB database (read-only) and
writes a privacy-preserving, window-scoped Parquet snapshot of Admin Insights
metrics plus a `manifest.json` describing the run.

Use it to keep durable, offline analytics of LibreChat activity, spend, quality,
and tool health without exporting message text or user PII.

## What you get

- Parquet tables for activity, messages, spend, agent usage, response quality,
  people snapshots, and optional usage/tool health metrics.
- A `manifest.json` recording the capture window, source, table row counts,
  skipped optional tables, and coverage notes.
- Stable hashed user keys (`HMAC-SHA256`) instead of raw user identifiers.

## Requirements

- Python 3.14+ and [uv](https://docs.astral.sh/uv/) (see `pyproject.toml`)
- Read-only MongoDB access to the LibreChat database
- A non-empty hash secret kept outside version control

## Quick start

Run the pipeline through `main.py` with `LIBRECHAT_MONGO_URI` and
`LIBRECHAT_CAPTURE_HASH_SECRET` set in the environment:

```bash
uv run python main.py \
  --mongo_db librechat \
  --output_dir ./captures \
  --runner=DirectRunner
```

Required settings:

| Setting | Environment variable |
|---|---|
| `--mongo_uri` | `LIBRECHAT_MONGO_URI` |
| `--mongo_db` | `LIBRECHAT_MONGO_DB` |
| `--output_dir` | `LIBRECHAT_CAPTURE_OUTPUT_DIR` |
| `--hash_secret` | `LIBRECHAT_CAPTURE_HASH_SECRET` (preferred) |

All capture flags have environment-variable fallbacks. Remaining arguments are
passed through to Apache Beam `PipelineOptions` (for example `--runner` and
DirectRunner options). See the [configuration reference](docs/configuration.md)
for every flag and its default.

Example using environment variables for secrets and an explicit window:

```bash
export LIBRECHAT_MONGO_URI='mongodb+srv://readonly:password@cluster.example.net/librechat'
export LIBRECHAT_CAPTURE_HASH_SECRET='a-long-random-secret'
uv run python main.py \
  --mongo_db librechat \
  --output_dir ./captures \
  --start 2026-01-01T00:00:00Z \
  --end 2026-03-01T00:00:00Z
```

Each run publishes `<output_dir>/<run_id>/` atomically with its Parquet tables
and `manifest.json`. Existing run directories are never overwritten. If LibreChat
usage stats are absent, the optional usage tables are skipped and recorded in
the manifest.

## Documentation

| Document | Audience | What it covers |
|---|---|---|
| [Configuration](docs/configuration.md) | Operators | CLI flags, environment fallbacks, validation, read-only and credential handling |
| [Output layout and manifest](docs/outputs.md) | Operators and consumers | Run directory layout, atomic publish, manifest fields |
| [Table catalog](docs/tables.md) | Analysts | Table schemas, column conventions, metric definitions |
| [Privacy model](docs/privacy.md) | Operators and security reviewers | Hashed keys, excluded fields, secret handling, cross-run linkability |
| [Usage stats and skip semantics](docs/usage-stats.md) | Analysts and operators | Optional usage/tool tables and when they are skipped |
| [Development and testing](docs/development.md) | Contributors | Local setup, test commands, project layout |
| [AGENTS.md](AGENTS.md) | Coding agents | Working agreement, invariants, repo map, change checklist |

## Tests

Run the default unit and pipeline test suite (no MongoDB or network required):

```bash
uv run pytest
```

MongoDB integration coverage is gated on `LIBRECHAT_TEST_MONGO_URI`. See
[Development and testing](docs/development.md#tests) for details.
