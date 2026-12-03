"""Pricing service - chain of responsibility"""
import logging
from dataclasses import replace
from typing import Tuple, Optional

from whale_tracker.models import TradeCandidate, PricedTrade
from whale_tracker.core.chains import is_stablecoin, wrapped_native
from whale_tracker.pipeline.token_meta import NATIVE, get_token_info
from whale_tracker.pricing.dexscreener import get_dex_price

logger = logging.getLogger(__name__)


def price_trade(candidate: TradeCandidate) -> PricedTrade:
    """
    Price a trade candidate using chain of responsibility.

    Priority:
    1. Stablecoin = $1
    2. Swap against a stablecoin (ratio is a USD price)
    3. CCXT (Binance, Bybit)
    4. DEX API (DexScreener)

    Returns PricedTrade with best available price.
    """
    token_out = candidate.token_out_addr
    chain = candidate.chain

    # Get symbol and decimals for main token
    symbol, decimals = get_token_info(token_out, chain)
    if not decimals:
        decimals = 18  # Default

    price_usd = None
    price_source = None
    confidence = "none"
    liquidity_usd = None

    # Method 1: Stablecoin
    if is_stablecoin(token_out, chain):
        price_usd = 1.0
        price_source = "stablecoin"
        confidence = "high"

    # Method 2: input leg is a stablecoin, so the swap ratio is a USD price
    if not price_usd and candidate.token_in_addr and is_stablecoin(candidate.token_in_addr, chain):
        price_usd = _price_from_swap(candidate)
        if price_usd:
            price_source = "stablecoin_swap"
            confidence = "high"

    # TODO: Method 4 & 5: CCXT and DEX API (Week 2.5)
    # For now, unpriced signals

    # Compute value USD
    try:
        amount_out_decimal = float(candidate.amount_out) / (10 ** decimals)
        value_usd = amount_out_decimal * (price_usd or 0) if price_usd else None
    except (ValueError, ZeroDivisionError):
        value_usd = None

    return PricedTrade(
        chain=candidate.chain,
        tx_hash=candidate.tx_hash,
        wallet_addr=candidate.wallet_addr,
        trade_type=candidate.trade_type,
        side=candidate.side,
        token_in_addr=candidate.token_in_addr,
        token_out_addr=candidate.token_out_addr,
        amount_in=candidate.amount_in,
        amount_out=candidate.amount_out,
        price_usd=price_usd or 0,
        value_usd=value_usd or 0,
        price_source=price_source or "unknown",
        liquidity_usd=liquidity_usd,
        confidence=confidence,
        timestamp=candidate.timestamp
    )


DEX_MIN_LIQUIDITY_FOR_MEDIUM = 100_000


async def price_trade_async(candidate: TradeCandidate) -> PricedTrade:
    """
    price_trade(), then DexScreener for anything still unpriced.

    Values the token the wallet received (token_out), or the one it sent for pure withdrawals.
    Decimals must be known: guessing 18 for an unknown token could be off by 10^12.
    """
    priced = price_trade(candidate)
    if priced.value_usd:
        return priced

    token, raw_amount = (
        (candidate.token_out_addr, candidate.amount_out)
        if candidate.token_out_addr
        else (candidate.token_in_addr, candidate.amount_in)
    )
    if not token:
        return priced

    _, decimals = get_token_info(token, candidate.chain)
    if decimals is None:
        return priced

    # DexScreener has no native-asset entry; the wrapped token trades at the same price
    lookup = wrapped_native(candidate.chain) if token.upper() == NATIVE else token
    if not lookup:
        return priced

    quote = await get_dex_price(candidate.chain, lookup)
    if quote is None:
        return priced

    try:
        value_usd = float(raw_amount) / (10 ** decimals) * quote.price_usd
    except (ValueError, TypeError):
        return priced

    confidence = "medium" if quote.liquidity_usd >= DEX_MIN_LIQUIDITY_FOR_MEDIUM else "low"
    return replace(
        priced,
        price_usd=quote.price_usd,
        value_usd=value_usd,
        price_source="dexscreener",
        liquidity_usd=quote.liquidity_usd,
        confidence=confidence,
    )


def base_token_addr(trade: PricedTrade) -> str:
    """
    The volatile asset of a trade (the "base"), whichever way the wallet traded:
    the non-stable leg of a stable<->asset swap. Falls back to token_out, or token_in
    when there is no token_out (pure withdrawal).
    """
    token_in, token_out = trade.token_in_addr, trade.token_out_addr
    if not token_out:
        return token_in
    if not token_in:
        return token_out
    in_stable = is_stablecoin(token_in, trade.chain)
    out_stable = is_stablecoin(token_out, trade.chain)
    if out_stable and not in_stable:
        return token_in
    if in_stable and not out_stable:
        return token_out
    return token_in if trade.side == "sell" else token_out


def base_token_price(trade: PricedTrade) -> Optional[float]:
    """
    USD price of the base token = value_usd / base_token_amount, for buys and sells alike.
    Never a stablecoin's $1: returns None if the base is a stablecoin, the trade is unpriced,
    or the base token's decimals are unknown (guessing could be off by orders of magnitude).
    """
    token = base_token_addr(trade)
    if not token or not trade.value_usd or is_stablecoin(token, trade.chain):
        return None

    raw = trade.amount_in if token == trade.token_in_addr else trade.amount_out
    _, decimals = get_token_info(token, trade.chain)
    if decimals is None:
        return None
    try:
        amount = float(raw) / 10 ** decimals
    except (TypeError, ValueError):
        return None
    return trade.value_usd / amount if amount > 0 else None


def _price_from_swap(candidate: TradeCandidate) -> Optional[float]:
    """Infer price from swap ratio"""
    try:
        amount_in = float(candidate.amount_in)
        amount_out = float(candidate.amount_out)

        token_in_info = get_token_info(candidate.token_in_addr, candidate.chain)
        token_out_info = get_token_info(candidate.token_out_addr, candidate.chain)

        in_decimals = token_in_info[1] or 18
        out_decimals = token_out_info[1] or 18

        # Normalize to same decimal places
        amount_in_normalized = amount_in / (10 ** in_decimals)
        amount_out_normalized = amount_out / (10 ** out_decimals)

        if amount_in_normalized > 0:
            # price = how many input tokens per 1 output token
            price = amount_in_normalized / amount_out_normalized
            return price
    except (ValueError, ZeroDivisionError):
        pass

    return None
