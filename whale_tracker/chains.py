"""
Chain registry: the ONE place that describes each supported network.

Adding a network = adding one ChainSpec to CHAINS (and its webhook to WEBHOOKS_JSON). Nothing else in the code
carries per-chain constants. The system is EVM-only: a chain is identified by its lowercase slug everywhere
(raw_events.chain, wallets.chain, signals.chain, ...) and addresses are lowercase 0x hex.

Token decimals are part of the registry because they differ per chain: USDT/USDC have 6 decimals on Ethereum and
Arbitrum but 18 on BNB Smart Chain. Every address below was checked against the chain itself.
"""
import re
from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional

ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")  # registry addresses must already be lowercase


@dataclass(frozen=True)
class TokenSpec:
    symbol: str
    decimals: int


@dataclass(frozen=True, eq=False)
class ChainSpec:
    slug: str                      # canonical key: "bsc"
    chain_id: int                  # EVM chain id (1, 42161, 56)
    name: str                      # human name
    tag: str                       # short tag shown at the start of every notification: "BSC"
    alchemy_network: str           # host prefix: <alchemy_network>.g.alchemy.com
    dexscreener_id: str            # DexScreener's chainId for this network
    native_symbol: str             # "ETH", "BNB"
    wrapped_native: str            # WETH / WBNB address: prices the native coin on DexScreener
    stablecoins: Mapping[str, TokenSpec] = field(default_factory=dict)  # priced at $1; decimals are per chain
    tokens: Mapping[str, TokenSpec] = field(default_factory=dict)       # other well-known tokens
    explorer: str = ""             # block explorer base URL, used for the links in alerts


CHAINS: Dict[str, ChainSpec] = {
    "ethereum": ChainSpec(
        slug="ethereum", chain_id=1, name="Ethereum", tag="ETH",
        alchemy_network="eth-mainnet", dexscreener_id="ethereum",
        native_symbol="ETH", wrapped_native="0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
        stablecoins={
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": TokenSpec("USDC", 6),
            "0xdac17f958d2ee523a2206206994597c13d831ec7": TokenSpec("USDT", 6),
            "0x6b175474e89094c44da98b954eedeac495271d0f": TokenSpec("DAI", 18),
        },
        tokens={"0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2": TokenSpec("WETH", 18)},
        explorer="https://etherscan.io",
    ),
    "arbitrum": ChainSpec(
        slug="arbitrum", chain_id=42161, name="Arbitrum One", tag="ARB",
        alchemy_network="arb-mainnet", dexscreener_id="arbitrum",
        native_symbol="ETH", wrapped_native="0x82af49447d8a07e3bd95bd0d56f35241523fbab1",
        stablecoins={
            "0xaf88d065e77c8cc2239327c5edb3a432268e5831": TokenSpec("USDC", 6),     # native USDC
            "0xff970a61a04b1ca14834a43f5de4533ebddb5f8a": TokenSpec("USDC.e", 6),   # bridged USDC
            "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": TokenSpec("USDT", 6),
            "0xda10009cbd5d07dd0460b53a3babe1f330651c0d": TokenSpec("DAI", 18),
        },
        tokens={"0x82af49447d8a07e3bd95bd0d56f35241523fbab1": TokenSpec("WETH", 18)},
        explorer="https://arbiscan.io",
    ),
    "bsc": ChainSpec(
        slug="bsc", chain_id=56, name="BNB Smart Chain", tag="BSC",
        alchemy_network="bnb-mainnet", dexscreener_id="bsc",
        native_symbol="BNB", wrapped_native="0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c",
        # BSC's pegged stablecoins are 18 decimals, NOT 6 like on Ethereum/Arbitrum (verified on-chain).
        stablecoins={
            "0x55d398326f99059ff775485246999027b3197955": TokenSpec("USDT", 18),
            "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d": TokenSpec("USDC", 18),
            "0xc5f0f7b66764f6ec8c8dff7ba683102295e16409": TokenSpec("FDUSD", 18),
            "0xe9e7cea3dedca5984780bafc599bd69add087d56": TokenSpec("BUSD", 18),
            "0x1af3f329e8be154074d8769d1ffa4ee058b1dbc3": TokenSpec("DAI", 18),
        },
        tokens={"0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c": TokenSpec("WBNB", 18)},
        explorer="https://bscscan.com",
    ),
}


# ----------------------------------------------------------------------------- lookups

def get_chain(slug: str) -> Optional[ChainSpec]:
    return CHAINS.get(slug)


def chain_tag(chain: str) -> str:
    """'[ARB]' for registered chains; unknown ones fall back to their slug upper-cased so a tag is never blank."""
    spec = CHAINS.get(chain)
    return f"[{spec.tag if spec else (chain or '?').upper()}]"


_HEX = re.compile(r"^0x[0-9a-fA-F]+$")


def explorer_link(chain: str, kind: str, value: Optional[str]) -> Optional[str]:
    """URL of a tx / address / token page on the chain's block explorer, or None. Only plain hex is ever linked,
    so nothing unexpected can end up inside an HTML attribute."""
    spec = CHAINS.get(chain)
    if not spec or not spec.explorer or kind not in ("tx", "address", "token") or not value or not _HEX.match(value):
        return None
    return f"{spec.explorer}/{kind}/{value}"


def known_token(chain: str, address: str) -> Optional[TokenSpec]:
    """A stablecoin or well-known token on this chain, with this chain's decimals."""
    spec = CHAINS.get(chain)
    if not spec:
        return None
    address = address.lower()
    return spec.stablecoins.get(address) or spec.tokens.get(address)


def is_stablecoin(token_addr: str, chain: str) -> bool:
    spec = CHAINS.get(chain)
    return bool(spec) and token_addr.lower() in spec.stablecoins


def native_symbol(chain: str, default: str = "Native coin") -> str:
    spec = CHAINS.get(chain)
    return spec.native_symbol if spec else default


def wrapped_native(chain: str) -> Optional[str]:
    spec = CHAINS.get(chain)
    return spec.wrapped_native if spec else None


def alchemy_network(chain: str) -> Optional[str]:
    spec = CHAINS.get(chain)
    return spec.alchemy_network if spec else None


def dexscreener_id(chain: str) -> Optional[str]:
    spec = CHAINS.get(chain)
    return spec.dexscreener_id if spec else None


# ----------------------------------------------------------------------------- validation

def _bad_address(value: str) -> bool:
    return not isinstance(value, str) or not ADDRESS_RE.match(value)


def validate_chain(spec: ChainSpec) -> List[str]:
    """Everything a chain needs in order to be enabled. Returns human-readable problems (empty = complete)."""
    problems = []
    for attr in ("name", "tag", "alchemy_network", "dexscreener_id", "native_symbol"):
        if not getattr(spec, attr, None) or not str(getattr(spec, attr)).strip():
            problems.append(f"'{attr}' is missing")
    if not isinstance(spec.chain_id, int) or spec.chain_id <= 0:
        problems.append("'chain_id' must be a positive integer")
    if spec.slug != spec.slug.lower() or not spec.slug:
        problems.append("'slug' must be lowercase and non-empty")
    if not str(spec.explorer).startswith("https://"):
        problems.append("'explorer' must be an https:// block explorer URL (used for the links in alerts)")
    if _bad_address(spec.wrapped_native):
        problems.append("'wrapped_native' must be a lowercase 0x address (needed to price the native coin)")
    if not spec.stablecoins:
        problems.append("no stablecoins declared (nothing could be priced at $1)")
    for group, table in (("stablecoins", spec.stablecoins), ("tokens", spec.tokens)):
        for address, token in table.items():
            if _bad_address(address):
                problems.append(f"{group}: '{address}' is not a lowercase 0x address")
            if not token.symbol:
                problems.append(f"{group}: {address} has no symbol")
            if not isinstance(token.decimals, int) or not 0 <= token.decimals <= 36:
                problems.append(f"{group}: {address} ({token.symbol}) has invalid decimals {token.decimals!r}")
    return problems


def validate_registry() -> Dict[str, List[str]]:
    """Problems per chain for the whole registry (used by tests; the app checks only the chains it enables)."""
    result = {}
    for slug, spec in CHAINS.items():
        problems = validate_chain(spec)
        if spec.slug != slug:
            problems.append(f"registered under '{slug}' but its slug is '{spec.slug}'")
        if problems:
            result[slug] = problems
    return result
