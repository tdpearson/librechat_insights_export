# Usage stats tables and skip semantics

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

See [output layout and manifest](outputs.md#manifest-fields) and
[table catalog](tables.md) for the resulting schemas.
