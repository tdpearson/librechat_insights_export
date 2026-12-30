# Proposal

## Why

LibreChat's Admin Insights dashboard computes usage, spend, quality, and tool-health metrics on demand from the application's MongoDB database, which ties analysis to the running app and its retention/deletion behavior. Teams that want durable, offline analysis of how a LibreChat deployment is used need a repeatable export of those same metrics that can be queried with standard analytics tooling without exposing personal data.

## What Changes

- Add an Apache Beam pipeline that reads a LibreChat MongoDB database (read-only, projected fields, bounded UTC window) and exports a partitioned Snapshot of Admin Insights metrics as a directory of Parquet tables.
- Cover the full Admin Insights surface: activity (hourly and daily), messages by endpoint/model, recorded token spend, agent usage, response quality, top and gone-quiet users, latest conversation metadata, item usage, tool results, and tool-call outcomes, plus a usage-coverage snapshot and a run manifest.
- Enforce aggregate + hashed-user privacy: no names, emails, message text, tool input/output, or raw user identifiers are read into or written to the dataset; user keys are stable HMAC-SHA256 hashes produced with a required caller-provided secret.
- Handle optional LibreChat data gracefully: item usage and tool-result tables are emitted only when the deployment's `itemusages`/`usagecoverages` data exists, with coverage and table status recorded in the manifest.
- Replace the placeholder `main.py` entry point (empty MongoDB read + no-op map) with the parameterized pipeline CLI.

## Capabilities

### New Capabilities

- `librechat-insights-capture`: Reading a LibreChat MongoDB deployment and producing a privacy-preserving, window-scoped Parquet snapshot of Admin Insights metrics with a manifest describing window, tables, row counts, and data coverage.

### Modified Capabilities

- None.

## Impact

- Affected code: `main.py` becomes the pipeline entry point; supporting modules and tests are added.
- Dependencies: existing `apache-beam` (2.77, includes `parquetio` and `mongodbio`) and its `pymongo`/`pyarrow`; no new runtime dependencies expected. Add a test dependency approach consistent with the project.
- Systems: read-only access to LibreChat's MongoDB collections (`messages`, `conversations`, `users`, `transactions`, `itemusages`, `usagecoverages`); outputs local or Beam-supported filesystem Parquet run directories.
- Configuration: new CLI flags for MongoDB URI/database, UTC window, output path, hash secret, tenant filter, and Atlas-compatible splitting.
