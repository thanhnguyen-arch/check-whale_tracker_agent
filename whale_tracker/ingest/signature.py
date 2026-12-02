"""HMAC-SHA256 signature verification for Alchemy webhooks"""
import hmac
import hashlib
import logging
from typing import Optional

logger = logging.getLogger(__name__)


def verify_alchemy_signature(body: bytes, signature: str, signing_key: str) -> bool:
    """
    Verify that an Alchemy webhook payload has a valid signature.

    Args:
        body: Raw request body bytes (never parse JSON before this)
        signature: X-Alchemy-Signature header value: plain hex HMAC-SHA256 digest, no prefix
            (an optional "0x" prefix is tolerated)
        signing_key: Alchemy webhook signing key for this chain

    Returns:
        True if signature is valid, False otherwise
    """
    if not signature or not signing_key:
        logger.warning("Missing signature or signing key")
        return False

    try:
        # Compute expected signature: HMAC-SHA256(signing_key, body), then hex-encode
        expected_sig = hmac.new(
            signing_key.encode(),
            body,
            hashlib.sha256
        ).hexdigest()

        received = signature[2:] if signature[:2].lower() == "0x" else signature

        # Compare with constant-time comparison to prevent timing attacks
        return hmac.compare_digest(expected_sig, received.lower())

    except Exception as e:
        logger.error(f"Signature verification error: {e}")
        return False
