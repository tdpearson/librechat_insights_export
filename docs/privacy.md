# Privacy model

The pipeline is designed so that sensitive LibreChat content and raw user
identifiers are excluded before data reaches any shuffle, table, or manifest.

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

See [configuration](configuration.md) for credential and environment handling,
and [table catalog](tables.md) for the exported columns.
