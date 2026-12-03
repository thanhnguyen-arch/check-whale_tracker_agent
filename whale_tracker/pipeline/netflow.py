"""Compute net flows per wallet per token per tx"""
import logging
from typing import Dict, Set, List, Optional
from collections import defaultdict

from whale_tracker.models import NormalizedTransfer, TradeCandidate
from whale_tracker.pipeline.token_meta import get_token_info

logger = logging.getLogger(__name__)


def real_value(t: NormalizedTransfer) -> float:
    """
    Amount in whole-token units, comparable across tokens with different decimals
    (raw amounts are not: 1 ETH = 1e18 raw but 100,000 USDC = 1e11 raw).

    1. Alchemy's own normalized `value` from the payload;
    2. else raw / 10**decimals, with decimals from the payload, then the known-token table.
    """
    if t.value is not None:
        return t.value
    decimals = t.decimals
    if not isinstance(decimals, int):
        decimals = get_token_info(t.token_addr, t.chain)[1]
    if not isinstance(decimals, int):
        decimals = 18
        logger.warning(f"No decimals for {t.token_addr} on {t.chain}; assuming 18 to rank legs")
    return int(t.amount) / (10 ** decimals)


def _largest_counterparty(tx_transfers: List[NormalizedTransfer], wallet: str, token: str, outgoing: bool) -> Optional[str]:
    """
    Address on the other side of the wallet's largest transfer of `token`.
    outgoing=True: receiver of the largest transfer the wallet sent.
    outgoing=False: sender of the largest transfer the wallet received.
    """
    best_amount, best_addr = -1, None
    for t in tx_transfers:
        if t.token_addr != token:
            continue
        if outgoing and t.from_addr == wallet and t.to_addr != wallet:
            other = t.to_addr
        elif not outgoing and t.to_addr == wallet and t.from_addr != wallet:
            other = t.from_addr
        else:
            continue
        amount = int(t.amount)
        if amount > best_amount:
            best_amount, best_addr = amount, other
    return best_addr


def compute_netflows(transfers: List[NormalizedTransfer]) -> List[TradeCandidate]:
    """
    Group transfers by tx_hash, compute net in/out per wallet.

    Strategy:
    - Group by tx_hash
    - For each wallet in the tx, compute:
      - What tokens came in (sum per token_addr)
      - What tokens went out (sum per token_addr)
    - Create TradeCandidate for each wallet with net flow

    Args:
        transfers: List of normalized transfers

    Returns:
        List of trade candidates (one per wallet per tx)
    """
    candidates = []

    # Group by tx_hash
    by_tx = defaultdict(list)
    for transfer in transfers:
        by_tx[transfer.tx_hash].append(transfer)

    # Process each tx
    for tx_hash, tx_transfers in by_tx.items():
        # Find all wallets in this tx
        wallets = set()
        for transfer in tx_transfers:
            wallets.add(transfer.from_addr)
            wallets.add(transfer.to_addr)

        # For each wallet, compute net flow
        for wallet in wallets:
            # Tokens this wallet received
            tokens_in = defaultdict(int)
            # Tokens this wallet sent
            tokens_out = defaultdict(int)
            # Same flows in whole-token units; legs are ranked by these, never by raw amounts
            real_in = defaultdict(float)
            real_out = defaultdict(float)

            for transfer in tx_transfers:
                # Skip internal/bridge transfers for now (classify later)

                if transfer.to_addr == wallet:
                    # Wallet received this token
                    tokens_in[transfer.token_addr] += int(transfer.amount)
                    real_in[transfer.token_addr] += real_value(transfer)

                if transfer.from_addr == wallet:
                    # Wallet sent this token
                    tokens_out[transfer.token_addr] += int(transfer.amount)
                    real_out[transfer.token_addr] += real_value(transfer)

            # Create candidates for significant flows
            # (We'll filter in classifier)

            # Check for swaps: token_in and token_out (net negative in one, net positive in another)
            in_tokens = {t: a for t, a in tokens_in.items() if a > 0}
            out_tokens = {t: a for t, a in tokens_out.items() if a > 0}

            if in_tokens and out_tokens:
                # Multi-leg swap - pick largest legs
                largest_in = max(in_tokens.items(), key=lambda x: real_in[x[0]])
                largest_out = max(out_tokens.items(), key=lambda x: real_out[x[0]])

                candidate = TradeCandidate(
                    chain=tx_transfers[0].chain,
                    tx_hash=tx_hash,
                    wallet_addr=wallet,
                    trade_type="swap",  # Will be verified in classifier
                    side="buy" if largest_in[0] != "NATIVE" else "sell",  # Rough heuristic
                    token_in_addr=largest_out[0],
                    token_out_addr=largest_in[0],
                    amount_in=str(largest_out[1]),
                    amount_out=str(largest_in[1]),
                    counterparty_addr=_largest_counterparty(tx_transfers, wallet, largest_out[0], outgoing=True),
                    timestamp=tx_transfers[0].timestamp
                )
                candidates.append(candidate)

            elif in_tokens and not out_tokens:
                # Only received tokens - deposit or receive
                for token_addr, amount in sorted(in_tokens.items(), key=lambda x: -real_in[x[0]]):
                    if amount > 0:
                        candidate = TradeCandidate(
                            chain=tx_transfers[0].chain,
                            tx_hash=tx_hash,
                            wallet_addr=wallet,
                            trade_type="deposit",  # Will be reclassified if it's a bridge
                            side="none",
                            token_in_addr="",
                            token_out_addr=token_addr,
                            amount_in="0",
                            amount_out=str(amount),
                            counterparty_addr=_largest_counterparty(tx_transfers, wallet, token_addr, outgoing=False),
                            timestamp=tx_transfers[0].timestamp
                        )
                        candidates.append(candidate)
                        break  # Only the largest token (by real value)

            elif out_tokens and not in_tokens:
                # Only sent tokens - withdraw or send
                for token_addr, amount in sorted(out_tokens.items(), key=lambda x: -real_out[x[0]]):
                    if amount > 0:
                        candidate = TradeCandidate(
                            chain=tx_transfers[0].chain,
                            tx_hash=tx_hash,
                            wallet_addr=wallet,
                            trade_type="withdraw",  # Will be reclassified if it's a bridge
                            side="none",
                            token_in_addr=token_addr,
                            token_out_addr="",
                            amount_in=str(amount),
                            amount_out="0",
                            counterparty_addr=_largest_counterparty(tx_transfers, wallet, token_addr, outgoing=True),
                            timestamp=tx_transfers[0].timestamp
                        )
                        candidates.append(candidate)
                        break  # Only the largest token (by real value)

    return candidates
