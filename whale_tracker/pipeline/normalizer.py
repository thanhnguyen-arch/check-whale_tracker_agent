"""Parse Alchemy ADDRESS_ACTIVITY into normalized transfers"""
import hashlib
from decimal import Decimal
import logging
from collections import Counter
from datetime import datetime
from typing import List, Dict, Any, Optional

from whale_tracker.models import NormalizedTransfer

logger = logging.getLogger(__name__)


def synthetic_log_index(category: str, from_addr: str, to_addr: str, token_addr: str,
                        amount: str, occurrence: int = 0) -> int:
    """
    Deterministic negative log_index for transfers without a real log index.

    Derived from the transfer's content, not its position in a payload, so the same
    transfer re-delivered in another payload dedupes, while different transfers of one tx
    (even split across payloads) never collide. `occurrence` separates identical
    transfers within one payload. Always negative, so it can't clash with real
    (non-negative) log indexes, and fits SQLite's signed 64-bit INTEGER.
    """
    key = f"{category}|{from_addr}|{to_addr}|{token_addr}|{amount}|{occurrence}"
    digest = hashlib.sha256(key.encode()).digest()
    return -(int.from_bytes(digest[:7], "big") + 1)


def normalize_alchemy_payload(payload: Dict[str, Any], chain: str) -> List[NormalizedTransfer]:
    """
    Parse Alchemy ADDRESS_ACTIVITY payload into transfers.

    Args:
        payload: Raw Alchemy webhook payload
        chain: Chain name (ethereum, arbitrum, etc)

    Returns:
        List of normalized transfers
    """
    transfers = []

    try:
        event = payload.get("event", {})
        activities = event.get("activity", [])

        seen: Counter = Counter()
        for activity in activities:
            tx_hash = activity.get("hash", "").lower()
            block = activity.get("blockNum")
            category = activity.get("category", "")

            # Parse block number from hex
            if block and isinstance(block, str):
                try:
                    block = int(block, 16)
                except (ValueError, TypeError):
                    block = 0

            # Token transfers
            if category == "token":
                transfer = _parse_token_transfer(activity, chain, tx_hash, block, seen)
                if transfer:
                    transfers.append(transfer)

            # Internal ETH transfers
            elif category == "internal":
                transfer = _parse_internal_transfer(activity, chain, tx_hash, block, seen)
                if transfer:
                    transfers.append(transfer)

            # External ETH transfers
            elif category == "external":
                transfer = _parse_external_transfer(activity, chain, tx_hash, block, seen)
                if transfer:
                    transfers.append(transfer)

    except Exception as e:
        logger.error(f"Error normalizing Alchemy payload: {e}")

    return transfers


def _native_amount(activity: Dict[str, Any]) -> str:
    """
    Wei amount of a native (external/internal) transfer. Prefer the exact rawValue Alchemy
    sends; the float `value` field loses precision above ~15 digits (1e18 * float is lossy).
    """
    raw = (activity.get("rawContract") or {}).get("rawValue")
    if raw:
        try:
            return str(int(raw, 16)) if str(raw).startswith("0x") else str(int(raw))
        except (TypeError, ValueError):
            pass
    value = activity.get("value")
    if isinstance(value, (int, float)):
        return str(int(Decimal(str(value)) * 10**18))
    return "0"


def _payload_value(activity: Dict[str, Any]) -> Optional[float]:
    """Alchemy's pre-normalized `value` (already divided by decimals), if present and numeric."""
    value = activity.get("value")
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _next_index(category: str, from_addr: str, to_addr: str, token_addr: str,
                amount: str, seen: Counter) -> int:
    key = (category, from_addr, to_addr, token_addr, amount)
    occurrence = seen[key]
    seen[key] += 1
    return synthetic_log_index(category, from_addr, to_addr, token_addr, amount, occurrence)


def _parse_token_transfer(activity: Dict[str, Any], chain: str, tx_hash: str, block: int, seen: Counter) -> NormalizedTransfer:
    """Parse ERC-20 token transfer"""
    try:
        from_addr = (activity.get("fromAddress") or "").lower()
        to_addr = (activity.get("toAddress") or "").lower()

        raw_contract = activity.get("rawContract", {})
        token_addr = (raw_contract.get("address") or "").lower()
        decimals = raw_contract.get("decimals", 18)
        raw_value = raw_contract.get("rawValue", "0")

        # Parse amount from rawValue (hex)
        try:
            if raw_value.startswith("0x"):
                amount = str(int(raw_value, 16))
            else:
                amount = raw_value
        except (ValueError, TypeError):
            amount = "0"

        # Real log index when present; otherwise synthesize (never default to 0: that collides)
        log = activity.get("log") or {}
        log_index_str = log.get("logIndex")
        try:
            log_index = int(log_index_str, 16) if str(log_index_str).startswith("0x") else int(log_index_str)
        except (ValueError, TypeError):
            log_index = _next_index("token", from_addr, to_addr, token_addr, amount, seen)

        # Get timestamp
        timestamp = datetime.fromisoformat(activity.get("blockTimestamp", datetime.now().isoformat()))

        return NormalizedTransfer(
            chain=chain,
            tx_hash=tx_hash,
            log_index=log_index,
            from_addr=from_addr,
            to_addr=to_addr,
            token_addr=token_addr,
            amount=amount,
            decimals=decimals,
            block=block,
            timestamp=timestamp,
            category="token",
            value=_payload_value(activity)
        )
    except Exception as e:
        logger.debug(f"Error parsing token transfer: {e}")
        return None


def _parse_internal_transfer(activity: Dict[str, Any], chain: str, tx_hash: str, block: int, seen: Counter) -> NormalizedTransfer:
    """Parse internal ETH transfer"""
    try:
        from_addr = (activity.get("fromAddress") or "").lower()
        to_addr = (activity.get("toAddress") or "").lower()
        amount = _native_amount(activity)

        log_index = _next_index("internal", from_addr, to_addr, "NATIVE", amount, seen)

        timestamp = datetime.fromisoformat(activity.get("blockTimestamp", datetime.now().isoformat()))

        return NormalizedTransfer(
            chain=chain,
            tx_hash=tx_hash,
            log_index=log_index,
            from_addr=from_addr,
            to_addr=to_addr,
            token_addr="NATIVE",  # ETH/native token
            amount=amount,
            decimals=18,
            block=block,
            timestamp=timestamp,
            category="internal",
            value=_payload_value(activity)
        )
    except Exception as e:
        logger.debug(f"Error parsing internal transfer: {e}")
        return None


def _parse_external_transfer(activity: Dict[str, Any], chain: str, tx_hash: str, block: int, seen: Counter) -> NormalizedTransfer:
    """Parse external ETH transfer"""
    try:
        from_addr = (activity.get("fromAddress") or "").lower()
        to_addr = (activity.get("toAddress") or "").lower()
        amount = _native_amount(activity)

        log_index = _next_index("external", from_addr, to_addr, "NATIVE", amount, seen)

        timestamp = datetime.fromisoformat(activity.get("blockTimestamp", datetime.now().isoformat()))

        return NormalizedTransfer(
            chain=chain,
            tx_hash=tx_hash,
            log_index=log_index,
            from_addr=from_addr,
            to_addr=to_addr,
            token_addr="NATIVE",
            amount=amount,
            decimals=18,
            block=block,
            timestamp=timestamp,
            category="external",
            value=_payload_value(activity)
        )
    except Exception as e:
        logger.debug(f"Error parsing external transfer: {e}")
        return None
