# Output layout and manifest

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

See the [table catalog](tables.md) for table columns and metric definitions, and
[usage stats and skip semantics](usage-stats.md) for when optional tables are
omitted.

## Manifest fields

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
