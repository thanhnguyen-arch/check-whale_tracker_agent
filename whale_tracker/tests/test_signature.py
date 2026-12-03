"""Tests for webhook signature verification"""
import json
import hmac
import hashlib
import pytest

from whale_tracker.ingest.signature import verify_alchemy_signature


def compute_signature(body: bytes, signing_key: str) -> str:
    """Helper to compute expected signature"""
    return "0x" + hmac.new(
        signing_key.encode(),
        body,
        hashlib.sha256
    ).hexdigest()


def test_valid_signature():
    """Test that a valid signature passes verification"""
    body = json.dumps({"test": "data"}).encode()
    signing_key = "whsk_test_secret_key_123"
    signature = compute_signature(body, signing_key)

    assert verify_alchemy_signature(body, signature, signing_key) is True


def test_invalid_signature():
    """Test that an invalid signature fails verification"""
    body = json.dumps({"test": "data"}).encode()
    signing_key = "whsk_test_secret_key_123"
    wrong_signature = "0xinvalidhash"

    assert verify_alchemy_signature(body, wrong_signature, signing_key) is False


def test_tampered_body():
    """Test that tampering with the body fails verification"""
    body = json.dumps({"test": "data"}).encode()
    signing_key = "whsk_test_secret_key_123"
    signature = compute_signature(body, signing_key)

    # Tamper with the body
    tampered_body = json.dumps({"test": "data", "extra": "field"}).encode()

    assert verify_alchemy_signature(tampered_body, signature, signing_key) is False


def test_wrong_key():
    """Test that using a different key fails verification"""
    body = json.dumps({"test": "data"}).encode()
    signing_key = "whsk_test_secret_key_123"
    signature = compute_signature(body, signing_key)

    wrong_key = "whsk_different_secret_key_456"

    assert verify_alchemy_signature(body, signature, wrong_key) is False


def test_missing_signature():
    """Test that missing signature fails verification"""
    body = json.dumps({"test": "data"}).encode()
    signing_key = "whsk_test_secret_key_123"

    assert verify_alchemy_signature(body, "", signing_key) is False
    assert verify_alchemy_signature(body, None, signing_key) is False


def test_missing_key():
    """Test that missing key fails verification"""
    body = json.dumps({"test": "data"}).encode()
    signature = "0xabcd"

    assert verify_alchemy_signature(body, signature, "") is False
    assert verify_alchemy_signature(body, signature, None) is False


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
