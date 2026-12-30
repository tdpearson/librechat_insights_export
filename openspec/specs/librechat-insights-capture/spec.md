# librechat-insights-capture Specification

## Purpose

Produces a privacy-preserving, window-scoped Parquet snapshot of LibreChat Admin Insights metrics from a LibreChat MongoDB database, with a manifest describing the capture window, tables, row counts, and data coverage.

## Requirements

### Requirement: Window-scoped capture
The pipeline SHALL capture a bounded UTC time window with an inclusive start and exclusive end. When the window is omitted, it SHALL default to the 60 days preceding the run start. Records outside the window SHALL NOT contribute to window-scoped measures.

#### Scenario: Explicit UTC window
- **WHEN** the caller supplies a start and end timestamp
- **THEN** the manifest records those UTC timestamps and only records with timestamps in `[start, end)` contribute to window-scoped measures

#### Scenario: Default window
- **WHEN** the caller omits the window
- **THEN** the capture uses the 60 UTC days preceding the run start and records that window in the manifest

### Requirement: Parquet dataset and manifest
Each run SHALL write a set of Parquet tables into a single run output directory together with a `manifest.json`. The manifest SHALL record the capture window, generation time, source database, schema version, table names, row counts, and any skipped tables or coverage limitations. A run that fails before completion SHALL NOT publish a partial run directory.

#### Scenario: Successful run layout
- **WHEN** a capture completes
- **THEN** the output directory contains the generated Parquet tables and a `manifest.json` whose table list and row counts match the files written

#### Scenario: Failed run does not publish partial output
- **WHEN** a required collection read or transform fails
- **THEN** no final run directory is published and the failure is reported

### Requirement: Activity metrics
The dataset SHALL include `activity_hourly` and `activity_daily` tables. Both SHALL provide message count, user message count, assistant message count, distinct active user count (users with saved messages), and distinct conversation count (conversations with saved messages) per UTC bucket. `activity_daily` SHALL additionally provide new user count from account creation timestamps.

#### Scenario: Activity bucketed by UTC hour and day
- **WHEN** saved messages exist in the window
- **THEN** `activity_hourly` aggregates them per UTC hour and `activity_daily` aggregates them per UTC day with the defined counts

#### Scenario: New accounts counted daily
- **WHEN** user accounts were created during a UTC day in the window
- **THEN** `activity_daily` reports that count as new users for that day

### Requirement: Message and model breakdown
The dataset SHALL include a `messages_daily` table grouped by UTC day, endpoint, model, and whether the message was created by a user, reporting message count and summed message token count. Messages with missing endpoint or model SHALL be retained with null dimension values rather than dropped.

#### Scenario: Breakdown by endpoint and model
- **WHEN** messages exist for multiple endpoints and models
- **THEN** `messages_daily` reports separate rows per day, endpoint, model, and sender type with counts and summed tokens

### Requirement: Token spend metrics
The dataset SHALL include a `spend_daily` table derived from LibreChat token transactions, grouped by UTC day, model, context, and token type. It SHALL report summed raw token amount, summed token value, derived USD spend (token value x 1e-6), and summed input, cache-write, and cache-read token counts. When no transaction data exists, the table SHALL be empty and the manifest SHALL note that spend was unavailable.

#### Scenario: Spend aggregated from transactions
- **WHEN** token transactions exist in the window
- **THEN** `spend_daily` reports per-day, model, context, and token-type sums including USD spend

#### Scenario: Transactions disabled
- **WHEN** the deployment has no token transaction records in the window
- **THEN** `spend_daily` contains no rows and the manifest notes that spend data was unavailable

### Requirement: Agent usage metrics
The dataset SHALL include an `agent_usage_daily` table grouped by UTC day and agent identifier, reporting conversation count, message count, and distinct active user count. Messages SHALL be attributed to an agent through their conversation's agent identifier; messages without an agent SHALL be retained with a null agent identifier.

#### Scenario: Messages attributed to agents
- **WHEN** messages belong to conversations with an agent identifier
- **THEN** `agent_usage_daily` counts those conversations, messages, and distinct users under that agent for each UTC day

### Requirement: Response quality metrics
The dataset SHALL include a `quality_daily` table grouped by UTC day, endpoint, and model, reporting assistant response count, error count, unfinished response count, finish-reason counts, and positive, negative, and total feedback counts.

#### Scenario: Quality outcomes counted
- **WHEN** assistant messages in the window have error flags, unfinished flags, finish reasons, or feedback ratings
- **THEN** `quality_daily` reports those outcomes per day, endpoint, and model

### Requirement: People snapshots with hashed identifiers
The dataset SHALL include `top_users`, `gone_quiet_users`, and `latest_conversations` snapshot tables. User identity in every table SHALL be represented only by a stable keyed hash of the user identifier. `top_users` SHALL report message and conversation counts; `gone_quiet_users` SHALL report users whose last message in the window becomes 28 days old during the window; `latest_conversations` SHALL report conversation metadata, message count, and token count without message text.

#### Scenario: Stable hashed user keys
- **WHEN** two runs use the same hash secret
- **THEN** the same user produces the same hashed user key in both runs, and no raw user identifier, name, or email appears in the output

#### Scenario: Gone-quiet users identified
- **WHEN** a user's last message in the window occurred 28 days or more before its end and crossed that age during the window
- **THEN** the user's hashed key and last message timestamp appear in `gone_quiet_users`

### Requirement: Item usage metrics from usage stats
When LibreChat usage-stat data exists, the dataset SHALL include an `item_usage_daily` table grouped by UTC day, item kind, and item identifier with uses, failed count, and distinct user count, without exporting per-user hashes.

#### Scenario: Item usage aggregated
- **WHEN** usage-stat rows for prompts, skills, MCP servers, or agents exist in the window
- **THEN** `item_usage_daily` reports uses, failed count, and distinct user count per day, kind, and item identifier

### Requirement: Tool health metrics from usage stats
When LibreChat usage-stat data exists, the dataset SHALL include a `tool_results_daily` table grouped by UTC day and tool identifier with calls, distinct users, and outcome counts (failed, timeout, empty, unstarted, exit), and a `tool_call_outcomes_daily` table grouped by UTC day, agent, and tool with call, miss, fault, and doubt counts.

#### Scenario: Tool outcomes aggregated
- **WHEN** usage-stat rows for tools or tool calls exist in the window
- **THEN** `tool_results_daily` and `tool_call_outcomes_daily` report the outcome and call/fault/doubt counts per day and tool

### Requirement: Usage coverage snapshot
When LibreChat usage-stat data exists, the dataset SHALL include a `usage_coverage` snapshot of per-tenant usage collection start dates and retention.

#### Scenario: Coverage recorded
- **WHEN** usage coverage records exist for a tenant
- **THEN** `usage_coverage` reports the tenant's collection start dates and retention days

### Requirement: Optional usage tables skipped when absent
When LibreChat usage-stat data is absent, the item usage, tool results, tool call outcomes, and usage coverage tables SHALL be skipped and the manifest SHALL note the omission.

#### Scenario: Usage stats absent
- **WHEN** the deployment has no usage-stat collections or records in the window
- **THEN** the optional usage tables are not written and the manifest records them as skipped

### Requirement: Privacy and data minimization
The pipeline SHALL read only the fields needed for the exported metrics and MUST NOT emit user names, emails, message text or content, attachment contents, tool inputs or outputs, or raw user identifiers. Hashed user keys SHALL be produced with HMAC-SHA256 using a caller-provided secret, and the secret MUST NOT appear in any output or manifest.

#### Scenario: Sensitive fields excluded
- **WHEN** the pipeline reads LibreChat collections containing message text, user emails, or tool results
- **THEN** none of those fields appear in any Parquet table or manifest entry

#### Scenario: Missing hash secret rejected
- **WHEN** the pipeline is started without a non-empty hash secret
- **THEN** it fails before reading from MongoDB and reports the missing configuration

### Requirement: Tenant scoping
Every exported table SHALL include a tenant identifier column when the source records carry one. The caller SHALL be able to restrict a capture to a single tenant; otherwise the capture SHALL include all tenants present in the window.

#### Scenario: Tenant column preserved
- **WHEN** captured records span tenants
- **THEN** each row retains its tenant identifier and the dataset can be filtered by tenant downstream

### Requirement: Connection configuration and read-only access
The pipeline SHALL obtain MongoDB connection details, database name, output path, and hash secret from explicit configuration (command-line options or environment variables), SHALL access MongoDB read-only, and SHALL NOT log credentials. Missing required configuration SHALL fail fast with an actionable error.

#### Scenario: Missing required configuration
- **WHEN** the MongoDB URI, database, output path, or hash secret is missing
- **THEN** the pipeline exits with a clear configuration error before opening a MongoDB connection

#### Scenario: Credentials not logged
- **WHEN** the pipeline runs with a connection URI containing credentials
- **THEN** logs and manifest output do not contain the credentials
