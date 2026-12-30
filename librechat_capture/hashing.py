"""Keyed HMAC-SHA256 user hashing helpers."""

from __future__ import annotations

import hashlib
import hmac
from typing import Any

from librechat_capture.config import ConfigError, ENV_HASH_SECRET

HASH_ALGORITHM = "HMAC-SHA256"


def require_hash_secret(secret: str | None) -> str:
    """Validate that a non-empty hash secret is configured."""
    if not isinstance(secret, str) or not secret.strip():
        raise ConfigError(
            f"Missing required configuration: --hash_secret (or {ENV_HASH_SECRET}) must be non-empty"
        )
    return secret


def user_key(secret: str, user_id: Any, tenant_id: Any = None) -> str:
    """Return a stable lowercase 64-char HMAC-SHA256 user key.

    The key is derived only from the user identifier so the same user maps to
    the same key across runs (and across tenants, which are kept in their own
    column). `tenant_id` is accepted for call-site clarity but not mixed into
    the message.
    """
    del tenant_id  # intentionally not part of the hash message
    key = require_hash_secret(secret).encode("utf-8")
    message = str(user_id).encode("utf-8")
    return hmac.new(key, message, hashlib.sha256).hexdigest()


# Alias with an explicit name for callers/tests.
hash_user_id = user_key
