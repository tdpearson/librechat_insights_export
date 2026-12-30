"""Capture configuration, CLI flag parsing, env fallbacks, and validation."""

from __future__ import annotations

import argparse
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Mapping, Sequence

DEFAULT_WINDOW_DAYS = 60
DEFAULT_PARQUET_CODEC = "snappy"
DEFAULT_LATEST_CONVERSATIONS_LIMIT = 100
ALLOWED_PARQUET_CODECS = frozenset({"none", "snappy", "gzip", "brotli", "zstd", "lz4"})
RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

ENV_MONGO_URI = "LIBRECHAT_MONGO_URI"
ENV_MONGO_DB = "LIBRECHAT_MONGO_DB"
ENV_START = "LIBRECHAT_CAPTURE_START"
ENV_END = "LIBRECHAT_CAPTURE_END"
ENV_OUTPUT_DIR = "LIBRECHAT_CAPTURE_OUTPUT_DIR"
ENV_RUN_ID = "LIBRECHAT_CAPTURE_RUN_ID"
ENV_HASH_SECRET = "LIBRECHAT_CAPTURE_HASH_SECRET"
ENV_TENANT_ID = "LIBRECHAT_CAPTURE_TENANT_ID"
ENV_MONGO_BUCKET_AUTO = "LIBRECHAT_CAPTURE_MONGO_BUCKET_AUTO"
ENV_PARQUET_CODEC = "LIBRECHAT_CAPTURE_PARQUET_CODEC"
ENV_LATEST_CONVERSATIONS_LIMIT = "LIBRECHAT_CAPTURE_LATEST_CONVERSATIONS_LIMIT"


class ConfigError(ValueError):
    """Raised when capture configuration is missing or invalid."""


class _CaptureArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that reports invalid options as ConfigError."""

    def error(self, message: str) -> None:  # type: ignore[override]
        raise ConfigError(f"Invalid configuration: {message}")


@dataclass(frozen=True)
class CaptureConfig:
    """Validated configuration for one capture run."""

    mongo_uri: str
    mongo_db: str
    start: datetime
    end: datetime
    output_dir: str
    run_id: str
    hash_secret: str
    tenant_id: str | None = None
    mongo_bucket_auto: bool = False
    parquet_codec: str = DEFAULT_PARQUET_CODEC
    latest_conversations_limit: int = DEFAULT_LATEST_CONVERSATIONS_LIMIT
    client_params: dict | None = None

    def safe_dict(self) -> dict:
        """Return a log-safe representation without credentials or the secret."""
        return {
            "mongo_uri": mask_mongo_uri(self.mongo_uri),
            "mongo_db": self.mongo_db,
            "start": isoformat_utc(self.start),
            "end": isoformat_utc(self.end),
            "output_dir": self.output_dir,
            "run_id": self.run_id,
            "hash_secret": "<redacted>",
            "tenant_id": self.tenant_id,
            "mongo_bucket_auto": self.mongo_bucket_auto,
            "parquet_codec": self.parquet_codec,
            "latest_conversations_limit": self.latest_conversations_limit,
        }


def mask_mongo_uri(uri: str | None) -> str:
    """Mask credentials embedded in a MongoDB connection URI."""
    if not uri:
        return ""
    return re.sub(r"(mongodb(?:\+srv)?://)([^/]+)@", r"\1***@", uri)


def redact_text(text: str, *, secret: str | None = None, uri: str | None = None) -> str:
    """Remove a known secret/URI and any embedded MongoDB credentials from text."""
    if not text:
        return text
    redacted = text
    if secret:
        redacted = redacted.replace(secret, "***")
    if uri:
        redacted = redacted.replace(uri, mask_mongo_uri(uri))
    return re.sub(r"(mongodb(?:\+srv)?://)([^/]+)@", r"\1***@", redacted)


def isoformat_utc(value: datetime) -> str:
    """Format an aware UTC datetime as an ISO-8601 string with a Z suffix."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def ensure_utc(value: datetime) -> datetime:
    """Normalize a datetime to an aware UTC datetime (naive values are UTC)."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def parse_timestamp(value: str, *, name: str) -> datetime:
    """Parse an ISO-8601 timestamp into an aware UTC datetime."""
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"Invalid {name} timestamp: expected a non-empty ISO-8601 UTC string")
    raw = value.strip()
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise ConfigError(
            f"Invalid {name} timestamp {value!r}: expected ISO-8601 UTC (e.g. 2026-01-01T00:00:00Z)"
        ) from exc
    return ensure_utc(parsed)


def _parse_bool(value: str | bool | None) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _pick(cli_value, env: Mapping[str, str], env_var: str):
    if cli_value is not None:
        return cli_value
    env_value = env.get(env_var)
    if env_value is None:
        return None
    return env_value


def build_parser() -> argparse.ArgumentParser:
    """Build the argparse parser for capture flags (Beam flags pass through)."""
    parser = _CaptureArgumentParser(
        prog="main.py",
        description=(
            "Export privacy-preserving LibreChat Admin Insights metrics from MongoDB "
            "to a window-scoped Parquet snapshot with a manifest. Unknown arguments "
            "are passed through to Apache Beam PipelineOptions."
        ),
    )
    parser.add_argument(
        "--mongo_uri",
        default=None,
        help=f"MongoDB connection URI (or {ENV_MONGO_URI}). Read-only access; never logged.",
    )
    parser.add_argument(
        "--mongo_db",
        default=None,
        help=f"MongoDB database name (or {ENV_MONGO_DB}).",
    )
    parser.add_argument(
        "--start",
        default=None,
        help=(
            "Inclusive UTC window start, ISO-8601 (or "
            f"{ENV_START}). Defaults to 60 days before the window end/run start."
        ),
    )
    parser.add_argument(
        "--end",
        default=None,
        help=(
            "Exclusive UTC window end, ISO-8601 (or "
            f"{ENV_END}). Defaults to the run start."
        ),
    )
    parser.add_argument(
        "--output_dir",
        default=None,
        help=(
            "Directory that will contain <run_id>/ snapshot directories (or "
            f"{ENV_OUTPUT_DIR})."
        ),
    )
    parser.add_argument(
        "--run_id",
        default=None,
        help=(
            "Optional run directory name (or "
            f"{ENV_RUN_ID}). Defaults to UTC YYYYMMDDTHHMMSSZ."
        ),
    )
    parser.add_argument(
        "--hash_secret",
        default=None,
        help=(
            "Non-empty secret for HMAC-SHA256 user keys (or "
            f"{ENV_HASH_SECRET}). Prefer the environment variable; value is never logged."
        ),
    )
    parser.add_argument(
        "--tenant_id",
        default=None,
        help=f"Optional tenant filter applied to every collection read (or {ENV_TENANT_ID}).",
    )
    parser.add_argument(
        "--mongo_bucket_auto",
        action="store_true",
        default=None,
        help=(
            "Use MongoDB $bucketAuto splitting instead of splitVector; recommended for "
            f"Atlas or selective windows (or {ENV_MONGO_BUCKET_AUTO}=true)."
        ),
    )
    parser.add_argument(
        "--parquet_codec",
        default=None,
        help=(
            "Parquet compression codec: none, snappy, gzip, brotli, zstd, lz4 "
            f"(default: {DEFAULT_PARQUET_CODEC}; or {ENV_PARQUET_CODEC})."
        ),
    )
    parser.add_argument(
        "--latest_conversations_limit",
        type=int,
        default=None,
        help=(
            "Maximum latest_conversations rows per tenant "
            f"(default: {DEFAULT_LATEST_CONVERSATIONS_LIMIT}; or {ENV_LATEST_CONVERSATIONS_LIMIT})."
        ),
    )
    return parser


def validate_config(config: CaptureConfig) -> None:
    """Fail fast on missing/invalid values before any MongoDB connection."""
    missing: list[str] = []
    if not isinstance(config.mongo_uri, str) or not config.mongo_uri.strip():
        missing.append(f"--mongo_uri (or {ENV_MONGO_URI})")
    if not isinstance(config.mongo_db, str) or not config.mongo_db.strip():
        missing.append(f"--mongo_db (or {ENV_MONGO_DB})")
    if not isinstance(config.output_dir, str) or not config.output_dir.strip():
        missing.append(f"--output_dir (or {ENV_OUTPUT_DIR})")
    if not isinstance(config.hash_secret, str) or not config.hash_secret.strip():
        missing.append(f"--hash_secret (or {ENV_HASH_SECRET})")
    if missing:
        raise ConfigError("Missing required configuration: " + ", ".join(missing))

    if not isinstance(config.start, datetime) or not isinstance(config.end, datetime):
        raise ConfigError("Capture window start and end must be datetimes")
    if ensure_utc(config.start) >= ensure_utc(config.end):
        raise ConfigError("Invalid capture window: --start must be earlier than --end")

    if not isinstance(config.latest_conversations_limit, int) or config.latest_conversations_limit < 1:
        raise ConfigError("--latest_conversations_limit must be a positive integer")

    codec = str(config.parquet_codec or "").lower()
    if codec not in ALLOWED_PARQUET_CODECS:
        raise ConfigError(
            "--parquet_codec must be one of: " + ", ".join(sorted(ALLOWED_PARQUET_CODECS))
        )

    if not isinstance(config.run_id, str) or not RUN_ID_PATTERN.match(config.run_id):
        raise ConfigError(
            "--run_id must be a single path-safe name (letters, digits, '.', '_', '-')"
        )


def parse_capture_args(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    now: datetime | None = None,
) -> tuple[CaptureConfig, list[str]]:
    """Parse capture flags with env fallbacks; return (config, passthrough args)."""
    env_map = os.environ if env is None else env
    now_utc = ensure_utc(now or datetime.now(timezone.utc))

    parser = build_parser()
    args, remaining = parser.parse_known_args(list(argv) if argv is not None else None)

    mongo_uri = _pick(args.mongo_uri, env_map, ENV_MONGO_URI)
    mongo_db = _pick(args.mongo_db, env_map, ENV_MONGO_DB)
    output_dir = _pick(args.output_dir, env_map, ENV_OUTPUT_DIR)
    run_id = _pick(args.run_id, env_map, ENV_RUN_ID)
    hash_secret = _pick(args.hash_secret, env_map, ENV_HASH_SECRET)
    tenant_id = _pick(args.tenant_id, env_map, ENV_TENANT_ID)
    start_raw = _pick(args.start, env_map, ENV_START)
    end_raw = _pick(args.end, env_map, ENV_END)

    bucket_auto_raw = _pick(args.mongo_bucket_auto, env_map, ENV_MONGO_BUCKET_AUTO)
    bucket_auto = _parse_bool(bucket_auto_raw)

    codec_raw = _pick(args.parquet_codec, env_map, ENV_PARQUET_CODEC)
    parquet_codec = str(codec_raw if codec_raw is not None else DEFAULT_PARQUET_CODEC).lower()

    limit_raw = _pick(args.latest_conversations_limit, env_map, ENV_LATEST_CONVERSATIONS_LIMIT)
    if limit_raw is None:
        limit = DEFAULT_LATEST_CONVERSATIONS_LIMIT
    elif isinstance(limit_raw, int):
        limit = limit_raw
    else:
        try:
            limit = int(str(limit_raw).strip())
        except ValueError as exc:
            raise ConfigError(
                f"--latest_conversations_limit (or {ENV_LATEST_CONVERSATIONS_LIMIT}) must be an integer"
            ) from exc

    end_dt = parse_timestamp(end_raw, name="--end") if end_raw is not None else now_utc
    if start_raw is not None:
        start_dt = parse_timestamp(start_raw, name="--start")
    else:
        start_dt = end_dt - timedelta(days=DEFAULT_WINDOW_DAYS)

    if run_id is None or run_id == "":
        run_id = now_utc.strftime("%Y%m%dT%H%M%SZ")

    if tenant_id is not None:
        tenant_id = str(tenant_id).strip() or None

    config = CaptureConfig(
        mongo_uri=mongo_uri or "",
        mongo_db=mongo_db or "",
        start=start_dt,
        end=end_dt,
        output_dir=output_dir or "",
        run_id=str(run_id),
        hash_secret=hash_secret or "",
        tenant_id=tenant_id,
        mongo_bucket_auto=bucket_auto,
        parquet_codec=parquet_codec,
        latest_conversations_limit=limit,
        client_params={},
    )
    validate_config(config)
    return config, remaining


def log_config(config: CaptureConfig, logger: logging.Logger | None = None) -> None:
    """Log a safe summary of the configuration (no secret or URI credentials)."""
    log = logger or logging.getLogger(__name__)
    safe = config.safe_dict()
    details = " ".join(f"{key}={value}" for key, value in safe.items())
    log.info("Capture configuration: %s", redact_text(details, uri=config.mongo_uri, secret=config.hash_secret))
