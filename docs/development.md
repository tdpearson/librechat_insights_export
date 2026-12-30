# Development and testing

## Setup

The project targets Python 3.14+ and uses `uv` for dependency management and
command execution. Sync the runtime and dev dependencies with:

```bash
uv sync
```

Runtime dependency: `apache-beam` (which brings `pymongo` and `pyarrow`). Dev
dependency: `pytest`.

## Project layout

```
main.py                     # CLI entry point; validates config before importing Beam
librechat_capture/
  config.py                 # flags, env fallbacks, validation, credential masking
  hashing.py                # HMAC-SHA256 user-key helper
  sources.py                # collection metadata, projections, filters, preflight, reads
  transforms.py             # Beam transforms per metric family
  schemas.py                # explicit PyArrow schemas and table metadata
  writer.py                 # Parquet writing, manifest, staged atomic publish
  pipeline.py               # pipeline graph assembly and run orchestration
tests/                      # unit, Beam pipeline, integration, and docs contract tests
docs/                       # reference documentation
openspec/                   # change proposal, design, spec, and task history
```

At a high level: `main.py` parses and validates configuration, preflight checks
MongoDB collections and filtered row counts, Beam reads inclusion-projected
documents over the UTC window, transforms aggregate each table, and `writer.py`
stages Parquet files plus `manifest.json` before atomically publishing the run
directory.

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

`tests/test_readme.py` is a documentation contract test: it checks that the
documentation set documents every CLI flag and environment variable, matches the
table schemas, covers manifest/privacy/skip claims, and keeps example commands
syntactically valid.
