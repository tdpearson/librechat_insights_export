from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import pytest

from librechat_capture.config import (
    ConfigError,
    ENV_HASH_SECRET,
    ENV_MONGO_URI,
    build_parser,
    log_config,
    mask_mongo_uri,
    parse_capture_args,
    redact_text,
    validate_config,
)

NOW = datetime(2026, 3, 15, 12, 30, 0, tzinfo=timezone.utc)


def _required_env():
    return {
        ENV_MONGO_URI: "mongodb://reader:s3cr3tPass@db.example.com:27017/librechat?authSource=admin",
        "LIBRECHAT_MONGO_DB": "librechat",
        "LIBRECHAT_CAPTURE_OUTPUT_DIR": "/tmp/capture-out",
        ENV_HASH_SECRET: "super-secret-hash-key",
    }


def test_defaults_window_run_id_and_codec():
    env = _required_env()
    config, remaining = parse_capture_args([], env=env, now=NOW)
    assert remaining == []
    assert config.mongo_db == "librechat"
    assert config.output_dir == "/tmp/capture-out"
    assert config.start == NOW - timedelta(days=60)
    assert config.end == NOW
    assert config.run_id == "20260315T123000Z"
    assert config.parquet_codec == "snappy"
    assert config.latest_conversations_limit == 100
    assert config.mongo_bucket_auto is False
    assert config.tenant_id is None


def test_cli_flags_override_env_and_beam_args_pass_through():
    env = _required_env()
    argv = [
        "--mongo_uri", "mongodb://localhost:27017",
        "--mongo_db", "other",
        "--start", "2026-01-01T00:00:00Z",
        "--end", "2026-02-01T00:00:00+00:00",
        "--output_dir", "/tmp/out2",
        "--run_id", "run-42",
        "--hash_secret", "cli-secret",
        "--tenant_id", "acme",
        "--mongo_bucket_auto",
        "--parquet_codec", "zstd",
        "--latest_conversations_limit", "7",
        "--runner=DirectRunner",
        "--direct_running_mode=multi_threading",
    ]
    config, remaining = parse_capture_args(argv, env=env, now=NOW)
    assert config.mongo_uri == "mongodb://localhost:27017"
    assert config.mongo_db == "other"
    assert config.start == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert config.end == datetime(2026, 2, 1, tzinfo=timezone.utc)
    assert config.output_dir == "/tmp/out2"
    assert config.run_id == "run-42"
    assert config.hash_secret == "cli-secret"
    assert config.tenant_id == "acme"
    assert config.mongo_bucket_auto is True
    assert config.parquet_codec == "zstd"
    assert config.latest_conversations_limit == 7
    assert remaining == ["--runner=DirectRunner", "--direct_running_mode=multi_threading"]


def test_env_fallbacks_for_newer_flags():
    env = _required_env()
    env.update({
        "LIBRECHAT_CAPTURE_START": "2026-01-01",
        "LIBRECHAT_CAPTURE_END": "2026-01-10T00:00:00Z",
        "LIBRECHAT_CAPTURE_RUN_ID": "env-run",
        "LIBRECHAT_CAPTURE_TENANT_ID": "tenant-1",
        "LIBRECHAT_CAPTURE_MONGO_BUCKET_AUTO": "true",
        "LIBRECHAT_CAPTURE_PARQUET_CODEC": "gzip",
        "LIBRECHAT_CAPTURE_LATEST_CONVERSATIONS_LIMIT": "25",
    })
    config, _ = parse_capture_args([], env=env, now=NOW)
    assert config.start == datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert config.end == datetime(2026, 1, 10, tzinfo=timezone.utc)
    assert config.run_id == "env-run"
    assert config.tenant_id == "tenant-1"
    assert config.mongo_bucket_auto is True
    assert config.parquet_codec == "gzip"
    assert config.latest_conversations_limit == 25


def test_only_end_given_defaults_start_to_60_days_before_end():
    env = _required_env()
    config, _ = parse_capture_args(["--end", "2026-02-01T00:00:00Z"], env=env, now=NOW)
    assert config.end == datetime(2026, 2, 1, tzinfo=timezone.utc)
    assert config.start == datetime(2026, 2, 1, tzinfo=timezone.utc) - timedelta(days=60)


def test_missing_required_values_lists_actionable_names_without_values():
    with pytest.raises(ConfigError) as exc_info:
        parse_capture_args([], env={}, now=NOW)
    message = str(exc_info.value)
    for expected in [
        "--mongo_uri",
        ENV_MONGO_URI,
        "--mongo_db",
        "--output_dir",
        "--hash_secret",
        ENV_HASH_SECRET,
    ]:
        assert expected in message


def test_empty_secret_is_rejected():
    env = _required_env()
    env[ENV_HASH_SECRET] = "   "
    with pytest.raises(ConfigError, match="hash_secret"):
        parse_capture_args([], env=env, now=NOW)


def test_validation_rejects_inverted_window_bad_limit_codec_and_run_id():
    env = _required_env()
    with pytest.raises(ConfigError, match="start.*earlier"):
        parse_capture_args(
            ["--start", "2026-02-01T00:00:00Z", "--end", "2026-01-01T00:00:00Z"],
            env=env,
            now=NOW,
        )
    with pytest.raises(ConfigError, match="latest_conversations_limit"):
        parse_capture_args(["--latest_conversations_limit", "0"], env=env, now=NOW)
    with pytest.raises(ConfigError, match="latest_conversations_limit"):
        parse_capture_args(["--latest_conversations_limit", "abc"], env=env, now=NOW)
    with pytest.raises(ConfigError, match="parquet_codec"):
        parse_capture_args(["--parquet_codec", "bogus"], env=env, now=NOW)
    with pytest.raises(ConfigError, match="run_id"):
        parse_capture_args(["--run_id", "../escape"], env=env, now=NOW)
    with pytest.raises(ConfigError, match="Invalid --start"):
        parse_capture_args(["--start", "not-a-date"], env=env, now=NOW)


def test_validated_config_direct_construction():
    env = _required_env()
    config, _ = parse_capture_args([], env=env, now=NOW)
    validate_config(config)
    bad = type(config)(**{**config.__dict__, "hash_secret": ""})
    with pytest.raises(ConfigError, match="hash_secret"):
        validate_config(bad)


def test_masking_and_redaction():
    uri = "mongodb+srv://alice:top%40secret@cluster0.example.net/librechat?retryWrites=true"
    masked = mask_mongo_uri(uri)
    assert "alice" not in masked and "top%40secret" not in masked
    assert masked == "mongodb+srv://***@cluster0.example.net/librechat?retryWrites=true"
    text = f"failed connecting to {uri} using key abc123"
    cleaned = redact_text(text, secret="abc123", uri=uri)
    assert "alice" not in cleaned
    assert "top%40secret" not in cleaned
    assert "abc123" not in cleaned
    assert uri not in cleaned


def test_log_config_masks_credentials_and_secret(caplog):
    env = _required_env()
    config, _ = parse_capture_args([], env=env, now=NOW)
    logger = logging.getLogger("test_config_logging")
    with caplog.at_level(logging.INFO, logger="test_config_logging"):
        log_config(config, logger=logger)
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "reader" not in logged
    assert "s3cr3tPass" not in logged
    assert "super-secret-hash-key" not in logged
    assert "mongodb://***@db.example.com" in logged
    assert "librechat" in logged
    assert "run_id=20260315T123000Z" in logged
    assert "<redacted>" in logged


def test_help_lists_all_capture_options(capsys):
    parser = build_parser()
    try:
        parser.parse_args(["--help"])
    except SystemExit as exc:
        assert exc.code == 0
    help_text = capsys.readouterr().out
    for flag in [
        "--mongo_uri",
        "--mongo_db",
        "--start",
        "--end",
        "--output_dir",
        "--run_id",
        "--hash_secret",
        "--tenant_id",
        "--mongo_bucket_auto",
        "--parquet_codec",
        "--latest_conversations_limit",
    ]:
        assert flag in help_text
