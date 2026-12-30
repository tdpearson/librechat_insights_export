from __future__ import annotations

import re
import shlex
from datetime import datetime, timezone
from pathlib import Path

from librechat_capture import config, schemas

ROOT = Path(__file__).resolve().parent.parent
README = ROOT / "README.md"
AGENTS = ROOT / "AGENTS.md"
DOCS_DIR = ROOT / "docs"
NOW = datetime(2026, 3, 15, tzinfo=timezone.utc)


def _doc_files() -> list[Path]:
    files = [README, AGENTS, *sorted(DOCS_DIR.glob("*.md"))]
    return [path for path in files if path.is_file()]


def _all_docs_text() -> str:
    return "\n\n".join(path.read_text() for path in _doc_files())


def _bash_blocks() -> list[str]:
    blocks: list[str] = []
    for path in _doc_files():
        text = path.read_text()
        blocks.extend(re.findall(r"```bash\n(.*?)```", text, flags=re.DOTALL))
    return blocks


def test_documentation_set_exists_and_relative_links_resolve():
    assert README.is_file()
    assert AGENTS.is_file()
    assert DOCS_DIR.is_dir()

    for path in _doc_files():
        text = path.read_text()
        for target in re.findall(r"\[[^\]]+\]\(([^)]+)\)", text):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            relative = target.split("#", 1)[0]
            if not relative:
                continue
            resolved = (path.parent / relative).resolve()
            assert resolved.exists(), (
                f"{path.relative_to(ROOT)} links to missing target {target}"
            )

    readme_text = README.read_text()
    for path in sorted(DOCS_DIR.glob("*.md")):
        assert f"docs/{path.name}" in readme_text, path.name


def test_readme_documents_all_cli_flags_and_env_vars():
    text = _all_docs_text()
    parser = config.build_parser()
    for action in parser._actions:
        for option in action.option_strings:
            if option in {"-h", "--help"}:
                continue
            assert option in text, option
    for env_var in [
        config.ENV_MONGO_URI,
        config.ENV_MONGO_DB,
        config.ENV_START,
        config.ENV_END,
        config.ENV_OUTPUT_DIR,
        config.ENV_RUN_ID,
        config.ENV_HASH_SECRET,
        config.ENV_TENANT_ID,
        config.ENV_MONGO_BUCKET_AUTO,
        config.ENV_PARQUET_CODEC,
        config.ENV_LATEST_CONVERSATIONS_LIMIT,
    ]:
        assert env_var in text, env_var


def test_readme_table_catalog_matches_schemas():
    text = _all_docs_text()
    for table_name, schema in schemas.TABLES.items():
        assert f"`{table_name}`" in text, table_name
        for column in schema.names:
            assert f"`{column}`" in text, (table_name, column)


def test_readme_manifest_and_privacy_sections_match_implementation():
    text = _all_docs_text()
    for field in ["schema_version", "run_id", "generated_at", "window", "source",
                  "tables", "notes", "hash_algorithm", "row_count", "skipped",
                  "reason", "collections_read", "optional_collections_present"]:
        assert field in text, field
    for claim in ["HMAC-SHA256", "64-character", "user_key", "actor",
                  "cross-run", "LIBRECHAT_CAPTURE_HASH_SECRET", "read-only",
                  "itemusages collection absent", "itemusages has no rows in window",
                  "usagecoverages collection absent", "usagecoverages has no records"]:
        assert claim in text, claim


def test_readme_example_commands_parse_and_are_consistent():
    blocks = _bash_blocks()
    parseable = 0
    for block in blocks:
        if "python main.py" not in block:
            continue
        env = {
            config.ENV_MONGO_URI: "mongodb://localhost:27017/librechat",
            config.ENV_HASH_SECRET: "example-secret",
        }
        for line in block.splitlines():
            line = line.strip()
            if line.startswith("export "):
                key, value = line[len("export "):].split("=", 1)
                env[key.strip()] = value.strip().strip("'\"")
        joined = block.replace("\\\n", " ")
        for line in joined.splitlines():
            line = line.strip()
            if not line.startswith("uv run python main.py"):
                continue
            parts = shlex.split(line)
            assert parts[:4] == ["uv", "run", "python", "main.py"]
            capture, remaining = config.parse_capture_args(parts[4:], env=env, now=NOW)
            assert capture.mongo_db == "librechat"
            assert all(flag.startswith("-") for flag in remaining)
            parseable += 1
    assert parseable == 2


def test_readme_testing_integration_command_references_existing_test():
    text = _all_docs_text()
    assert "uv run pytest" in text
    assert "LIBRECHAT_TEST_MONGO_URI" in text
    integration_test = Path(__file__).resolve().parent / "test_integration_mongo.py"
    assert integration_test.is_file()
    assert "tests/test_integration_mongo.py" in text
