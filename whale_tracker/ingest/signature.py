"""HMAC-SHA256 signature verification for Alchemy webhooks."""
import hashlib
import hmac
import logging
from typing import Optional, Union

logger = logging.getLogger(__name__)


def verify_alchemy_signature(
    body: Union[bytes, bytearray, memoryview],
    signature: Optional[str],
    signing_key: Optional[str],
) -> bool:
    """
    Verify that an Alchemy webhook payload has a valid HMAC-SHA256 signature.

    Args:
        body: Raw request body bytes (never parse JSON before this)
        signature: X-Alchemy-Signature header value: plain hex HMAC-SHA256 digest, no prefix
            (an optional "0x" prefix is tolerated)
        signing_key: Alchemy webhook signing key for this chain

    Returns:
        True if signature is valid, False otherwise
    """
    if not isinstance(body, (bytes, bytearray, memoryview)):
        logger.warning("Invalid body type for signature verification")
        return False

    if not isinstance(signature, str) or not isinstance(signing_key, str):
        logger.warning("Missing signature or signing key")
        return False

    sig_clean = signature.strip()
    key_clean = signing_key.strip()
    if not sig_clean or not key_clean:
        logger.warning("Missing signature or signing key")
        return False

    try:
        expected_sig = hmac.new(
            key_clean.encode("utf-8"),
            bytes(body),
            hashlib.sha256,
        ).hexdigest()

        received = sig_clean[2:] if sig_clean[:2].lower() == "0x" else sig_clean
        if not received.isascii():
            return False

        # Constant-time comparison on ASCII bytes to prevent timing attacks and non-ASCII TypeError
        return hmac.compare_digest(
            expected_sig.encode("ascii"),
            received.lower().encode("ascii"),
        )
    except Exception:
        logger.error("Signature verification failed due to unexpected input error")
        return False
