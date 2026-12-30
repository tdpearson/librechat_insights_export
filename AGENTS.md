# AGENTS.md

Working agreement and context map for coding agents in this repository. The
user-facing entry point is [README.md](README.md); detailed reference lives in
[docs/](docs/). This file summarizes non-obvious constraints and points to the
canonical source for each topic.

## Project summary

Apache Beam pipeline that reads a LibreChat MongoDB database read-only over a
bounded UTC window and writes a privacy-preserving Parquet snapshot of Admin
Insights metrics plus `manifest.json`. Python 3.14+, `uv`, `apache-beam>=2.77`,
`pytest`. No new runtime dependencies unless truly required.

## Commands

- Sync dependencies: `uv sync`
- Default tests (no MongoDB or network): `uv run pytest`
- Documentation contract test: `uv run pytest tests/test_readme.py`
- CLI help: `uv run python main.py --help`
- MongoDB integration test (seeds and drops a temporary database):
  `LIBRECHAT_TEST_MONGO_URI='mongodb://localhost:27017' uv run pytest tests/test_integration_mongo.py`

## Architecture and data flow

1. `main.py`: parse capture flags and validate config first (`ConfigError`
   exits 2); only then import Beam/pipeline modules, build `PipelineOptions`
   from passthrough args, and call `run_capture`; unexpected failures are
   redacted and exit 1.
2. `librechat_capture/config.py`: `CaptureConfig`, CLI flags with env
   fallbacks (CLI wins), UTC window defaults (60 days ending at run start),
   validation, URI masking, and text redaction.
3. `librechat_capture/sources.py`: collection names, inclusion-only
   `PROJECTION_FIELDS`, window filters (`createdAt` for event collections,
   `day` for `itemusages`, none for `usagecoverages`; optional `tenantId`),
   pymongo preflight (required collection checks, filtered counts, coverage
   rows), and Beam read branches that skip empty slices and strip `_id`.
4. `librechat_capture/hashing.py`: required non-empty hash secret and
   `user_key` (lowercase 64-char hex HMAC-SHA256 of `str(user_id)`; tenant is
   not mixed in).
5. `librechat_capture/transforms.py`: Beam transforms per metric family.
6. `librechat_capture/schemas.py`: explicit PyArrow schemas, `TABLE_ORDER`,
   required/optional/usage table tuples, and `FORBIDDEN_COLUMN_NAMES`.
7. `librechat_capture/writer.py`: sibling staging directory, schemaful
   `WriteToParquet`, zero-row PyArrow files, manifest built from Parquet
   metadata, atomic `os.replace`, and cleanup on failure.
8. `librechat_capture/pipeline.py`: preflight/synthetic wiring, table assembly,
   optional-table skip plan and manifest notes, `run_capture`.

## Non-negotiable invariants

- **Privacy by construction.** Reads are inclusion-only allow-lists; never add
  message text/content, titles, attachments/files, names, emails, passwords,
  metadata, tool input/output, or raw user identifiers. `actor` is counted then
  dropped; `_id` is only retained for Beam range tracking and stripped before
  transforms. `tests/test_schemas.py` enforces forbidden column names.
- **Secret and credential handling.** Never write the hash secret or URI
  credentials to logs, Parquet, or the manifest. A missing/blank secret must fail
  before any MongoDB connection. Keep masking/redaction paths intact.
- **Read-only MongoDB.** Never add writes, deletes, or index creation. Missing
  required collections fail with an actionable `PreflightError`.
- **Fail-fast configuration.** Validate required values, window
  (`start < end`), run ID safety, codec allow-list, and positive limit before
  connecting. Capture windows are UTC `[start, end)`.
- **Output contract.** Non-skipped tables always have at least one Parquet file
  with the explicit schema, including zero-row tables. Skipped optional tables
  have no directory and report `skipped: true`, `row_count: 0`, and the exact
  reason in the manifest. Existing run directories are never overwritten.
  Publishing is staged then `os.replace` (local/POSIX assumption).
- **Optional usage stats.** `item_usage_daily`, `tool_results_daily`, and
  `tool_call_outcomes_daily` depend on `itemusages` existing with rows in the
  window; `usage_coverage` depends on `usagecoverages` records. Reason strings
  and `source.optional_collections_present` are part of the contract.
- **Beam/Mongo quirks.** `ReadFromMongoDB` requires `_id` in projections and
  raises on empty collections/slices, hence preflight counts and synthetic
  empty branches. Its default `splitVector` splitting ignores custom filters;
  `--mongo_bucket_auto` uses `$bucketAuto` (recommended for Atlas/selective
  windows).
- **Tests.** Default `uv run pytest` must stay free of MongoDB/network
  requirements. Integration behavior belongs behind `LIBRECHAT_TEST_MONGO_URI`.

## Where to change what

| Change | Code | Canonical docs |
|---|---|---|
| CLI flag/env behavior or validation | `librechat_capture/config.py`, `main.py` | `docs/configuration.md` |
| Collection projections, filters, preflight | `librechat_capture/sources.py` | `docs/privacy.md`, `docs/configuration.md` |
| User hashing or secret rules | `librechat_capture/hashing.py` | `docs/privacy.md` |
| Table columns, types, or ordering | `librechat_capture/schemas.py` | `docs/tables.md` |
| Metric calculations | `librechat_capture/transforms.py` | `docs/tables.md` |
| Output layout, manifest, atomic publish | `librechat_capture/writer.py` | `docs/outputs.md` |
| Optional usage-table skip behavior | `librechat_capture/pipeline.py`, `sources.py` | `docs/usage-stats.md` |
| Tests, setup, dev workflow | `tests/`, `pyproject.toml` | `docs/development.md` |

## Documentation map and rules

- `README.md` is the concise user landing page (overview, quick start, doc
  index). Do not move deep reference tables back into it.
- `docs/configuration.md` owns flags/env/defaults and credential handling.
- `docs/outputs.md` owns run layout, staging/publish, and manifest fields.
- `docs/tables.md` owns schemas, column types, and metric definitions.
- `docs/privacy.md` owns hashed keys, excluded fields, and linkability.
- `docs/usage-stats.md` owns optional usage tables and skip reasons.
- `docs/development.md` owns setup, layout, and test commands.
- `AGENTS.md` (this file) owns agent guardrails and change routing; link to
  canonical docs instead of duplicating their tables.
- `openspec/changes/librechat-insights-capture/` holds the original proposal,
  design, spec, and tasks; treat it as historical context, not a doc to rewrite
  for routine changes.
- Keep each fact in one canonical file and cross-link. Update docs in the same
  change as behavior changes. `tests/test_readme.py` validates the whole doc set
  (flags/env, table catalog, manifest/privacy/skip claims, example commands,
  and relative links), so update it if the documentation layout changes.
- Run `uv run pytest` before finishing; at minimum run
  `uv run pytest tests/test_readme.py` plus tests covering changed code.
