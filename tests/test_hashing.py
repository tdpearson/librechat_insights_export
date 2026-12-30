from __future__ import annotations

import hashlib
import hmac
import re

import pytest

from librechat_capture import hashing
from librechat_capture.config import ConfigError


def test_user_key_is_stable_lowercase_hmac_sha256():
    secret = "long-random-secret"
    key = hashing.user_key(secret, "user-123")
    assert re.fullmatch(r"[0-9a-f]{64}", key)
    expected = hmac.new(secret.encode("utf-8"), b"user-123", hashlib.sha256).hexdigest()
    assert key == expected
    assert hashing.user_key(secret, "user-123") == key
    assert hashing.hash_user_id(secret, "user-123") == key
    assert key != "user-123"
    assert secret not in key


def test_user_key_is_stable_across_runs_and_tenants_but_differs_by_secret():
    assert hashing.user_key("secret-a", "u1") == hashing.user_key("secret-a", "u1")
    assert hashing.user_key("secret-a", "u1", tenant_id="t1") == hashing.user_key(
        "secret-a", "u1", tenant_id="t2"
    )
    assert hashing.user_key("secret-a", "u1") != hashing.user_key("secret-b", "u1")
    assert hashing.user_key("secret-a", "u1") != hashing.user_key("secret-a", "u2")


def test_user_key_normalizes_identifier_to_string():
    assert hashing.user_key("s", 42) == hashing.user_key("s", "42")
    class FakeObjectId:
        def __str__(self):
            return "65a1b2c3d4e5f60123456789"
    assert hashing.user_key("s", FakeObjectId()) == hashing.user_key(
        "s", "65a1b2c3d4e5f60123456789"
    )


@pytest.mark.parametrize("secret", ["", "   ", None])
def test_missing_or_blank_secret_is_rejected(secret):
    with pytest.raises(ConfigError, match="hash_secret"):
        hashing.user_key(secret, "user-1")
    with pytest.raises(ConfigError, match="hash_secret"):
        hashing.require_hash_secret(secret)


def test_require_hash_secret_returns_value():
    assert hashing.require_hash_secret("abc") == "abc"
