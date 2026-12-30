# Table catalog

All timestamps are UTC `timestamp[us, tz=UTC]`; `day` columns are `date32`;
counts are `int64`; monetary/token-value sums are `float64`; `tenant_id` is
nullable on every table. Explicit PyArrow schemas live in
`librechat_capture/schemas.py`.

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

## Metric notes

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

The optional usage-stats tables (`item_usage_daily`, `tool_results_daily`,
`tool_call_outcomes_daily`, and `usage_coverage`) are described in
[usage stats and skip semantics](usage-stats.md).
