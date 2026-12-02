"""Decode pending Uniswap-V2-style router swaps (ETH <-> token) from raw transaction calldata.

Only the six ETH-leg functions are decoded: they are exactly the "swap exact ETH for token" / "swap token for ETH"
legs that volume farmers use, and they identify the token unambiguously (path[-1] for buys, path[0] for sells).
Anything else (token<->token, V3, Universal Router, aggregators) returns None and is passed through untouched.
"""
from dataclasses import dataclass
from typing import Any, Dict, Optional

from eth_abi import decode as abi_decode
from eth_utils import keccak

_BUY_SIGS = (
    "swapExactETHForTokens(uint256,address[],address,uint256)",
    "swapETHForExactTokens(uint256,address[],address,uint256)",
    "swapExactETHForTokensSupportingFeeOnTransferTokens(uint256,address[],address,uint256)",
)
_SELL_SIGS = (
    "swapExactTokensForETH(uint256,uint256,address[],address,uint256)",
    "swapTokensForExactETH(uint256,uint256,address[],address,uint256)",
    "swapExactTokensForETHSupportingFeeOnTransferTokens(uint256,uint256,address[],address,uint256)",
)


def _selector(sig: str) -> bytes:
    return keccak(text=sig)[:4]


def _arg_types(sig: str) -> list:
    return sig[sig.index("(") + 1:-1].split(",")


# selector -> (side, abi arg types, index of the `path` argument)
_SELECTORS: Dict[bytes, tuple] = {}
for _sig in _BUY_SIGS:
    _SELECTORS[_selector(_sig)] = ("buy", _arg_types(_sig), 1)
for _sig in _SELL_SIGS:
    _SELECTORS[_selector(_sig)] = ("sell", _arg_types(_sig), 2)


@dataclass(frozen=True)
class SwapIntent:
    """A pending swap from the signer's point of view. Addresses are lowercased."""
    tx_hash: str
    wallet: str       # tx.from (the signer), not the `to` recipient argument
    router: str
    token: str
    side: str         # "buy" (ETH -> token) or "sell" (token -> ETH)
    eth_value_wei: int  # ETH sent with a buy; 0 for sells (proceeds are unknown until mined)


def _to_bytes(data: Any) -> bytes:
    if isinstance(data, (bytes, bytearray)):
        return bytes(data)
    if isinstance(data, str):
        return bytes.fromhex(data[2:] if data.startswith("0x") else data)
    return bytes(data or b"")  # HexBytes


def _to_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value, 16) if value.startswith("0x") else int(value)
    return 0


def _hex(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return "0x" + bytes(value).hex()
    return str(value or "").lower()


def decode_swap(tx: Dict[str, Any]) -> Optional[SwapIntent]:
    """SwapIntent for a supported router call, else None. Never raises on malformed input."""
    data = _to_bytes(tx.get("input") or tx.get("data") or b"")
    entry = _SELECTORS.get(data[:4])
    if entry is None:
        return None
    side, types, path_idx = entry
    try:
        args = abi_decode(types, data[4:])
    except Exception:  # truncated / garbage calldata: not our problem, let it through
        return None
    path = args[path_idx]
    if len(path) < 2:
        return None
    token = path[-1] if side == "buy" else path[0]
    return SwapIntent(
        tx_hash=_hex(tx.get("hash")),
        wallet=str(tx.get("from") or "").lower(),
        router=str(tx.get("to") or "").lower(),
        token=str(token).lower(),
        side=side,
        eth_value_wei=_to_int(tx.get("value")) if side == "buy" else 0,
    )
