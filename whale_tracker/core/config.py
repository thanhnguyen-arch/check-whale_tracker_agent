"""Configuration loader for Whale Tracker.

All sensitive credentials (database URLs/passwords, Alchemy keys, Telegram tokens, API keys)
are loaded strictly from environment variables via `os.getenv` with no hardcoded secret fallbacks.
"""
import json
import os
from pathlib import Path
from typing import Dict, Optional
from urllib.parse import quote_plus
from dotenv import load_dotenv

from whale_tracker.core import chains

load_dotenv()
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

_PLACEHOLDER_PREFIXES = ("your_",)
_PLACEHOLDER_SUFFIXES = ("_here",)
_PLACEHOLDER_SUBSTRINGS = ("[your-", "<password>", "<project-ref>", "changeme")


def _missing(value: Optional[str]) -> bool:
    """True when empty or an unedited placeholder copied from .env.example."""
    if not value:
        return True
    stripped = value.strip()
    if not stripped:
        return True
    lower = stripped.lower()
    return (
        lower.startswith(_PLACEHOLDER_PREFIXES)
        or lower.endswith(_PLACEHOLDER_SUFFIXES)
        or any(tok in lower for tok in _PLACEHOLDER_SUBSTRINGS)
    )


def _env_raw(*names: str) -> str:
    """Return the first non-empty environment variable value among `names`, or '' (never a hardcoded secret)."""
    for name in names:
        val = os.getenv(name)
        if val is not None and val.strip():
            return val.strip()
    return ""


def _env_optional_secret(*names: str) -> str:
    """Load an optional secret strictly from environment variables, ignoring `.env.example` placeholders."""
    val = _env_raw(*names)
    return "" if _missing(val) else val


def _build_database_url_from_env() -> str:
    """Load DATABASE_URL strictly from env, or assemble it from discrete DB_* env vars if all are set."""
    direct = _env_raw("DATABASE_URL")
    if direct:
        return direct
    db_host = _env_raw("DB_HOST")
    db_user = _env_raw("DB_USER")
    db_password = os.getenv("DB_PASSWORD")
    db_name = _env_raw("DB_NAME")
    if db_host and db_user and db_password and db_name:
        db_port = _env_raw("DB_PORT") or "5432"
        return f"postgresql://{quote_plus(db_user)}:{quote_plus(db_password)}@{db_host}:{db_port}/{db_name}"
    return ""


def require_secret(*names: str) -> str:
    """Strictly fetch a required secret from environment variables, raising RuntimeError if unset or placeholder."""
    val = _env_raw(*names)
    if _missing(val):
        joined = " / ".join(names)
        raise RuntimeError(f"Required secret environment variable ({joined}) is not configured")
    return val


# Telegram (strictly from env, no hardcoded token fallback)
TELEGRAM_TOKEN = _env_raw("TELEGRAM_TOKEN", "TELEGRAM_BOT_TOKEN")
ALLOWED_CHAT_IDS = [int(x.strip()) for x in (os.getenv("ALLOWED_CHAT_IDS") or "").split(",") if x.strip()]

# Alchemy (per-chain webhooks + signing key, strictly from env)
# Format: WEBHOOKS_JSON='{"ethereum":{"id":"wh_xxx","signing_key":"whsk_xxx"},"arbitrum":{...}}'
WEBHOOKS_JSON = os.getenv("WEBHOOKS_JSON") or "{}"
_WEBHOOKS_ERROR = None        # WEBHOOKS_JSON is not parseable JSON
_WEBHOOKS_SHAPE_ERROR = None  # ... or is JSON of the wrong shape
try:
    WEBHOOKS: Dict[str, Dict[str, str]] = json.loads(WEBHOOKS_JSON)
except json.JSONDecodeError as e:
    WEBHOOKS = {}
    _WEBHOOKS_ERROR = str(e)
else:
    if not isinstance(WEBHOOKS, dict):  # e.g. a list: valid JSON, wrong shape
        _WEBHOOKS_SHAPE_ERROR = f'expected an object {{"chain": {{"id": ..., "signing_key": ...}}}}, got {type(WEBHOOKS).__name__}'
        WEBHOOKS = {}

ALCHEMY_SIGNING_KEY = _env_optional_secret("ALCHEMY_SIGNING_KEY", "ALCHEMY_WEBHOOK_SIGNING_KEY")
ALCHEMY_API_KEY = _env_raw("ALCHEMY_API_KEY")
ALCHEMY_AUTH_TOKEN = _env_raw("ALCHEMY_AUTH_TOKEN")
# Optional explicit JSON-RPC endpoint (used by scripts/live_shadow_test.py); the app itself
# builds per-chain Alchemy URLs from ALCHEMY_API_KEY.
RPC_URL = _env_raw("RPC_URL")

# OpenAI (optional for MVP; strictly from env)
OPENAI_API_KEY = _env_optional_secret("OPENAI_API_KEY")

# LLM Configuration
LLM_MODEL = os.getenv("LLM_MODEL") or "gpt-4o-mini"
LLM_TIMEOUT = int(os.getenv("LLM_TIMEOUT") or "10")

# Database
# PostgreSQL/Supabase URL (postgresql://... is switched to the asyncpg driver automatically).
# Empty -> fall back to the local SQLite file at DATABASE_PATH.
DATABASE_URL = _build_database_url_from_env()
DATABASE_PATH = os.getenv("DATABASE_PATH") or "whale_tracker.db"

# Server
WEBHOOK_PORT = int(os.getenv("WEBHOOK_PORT", "8000"))

# Signal configuration
USD_THRESHOLD = float(os.getenv("USD_THRESHOLD", "50000"))
# Aggregation window and consensus (the older AGGREGATION_WINDOW_MINUTES / CONSENSUS_WALLET_COUNT names still work)
WINDOW_SIZE_MINUTES = int(os.getenv("WINDOW_SIZE_MINUTES") or os.getenv("AGGREGATION_WINDOW_MINUTES") or "15")
CONSENSUS_MIN_WALLETS = int(os.getenv("CONSENSUS_MIN_WALLETS") or os.getenv("CONSENSUS_WALLET_COUNT") or "3")
AGGREGATION_ENABLED = os.getenv("AGGREGATION_ENABLED", "true").lower() == "true"
# true: a lone signal waits out the window in case more wallets join (quiet, delayed up to WINDOW_SIZE_MINUTES);
# false: it is sent at once and a consensus alert follows if enough wallets join (fast, noisier)
AGGREGATION_HOLD_SINGLES = os.getenv("AGGREGATION_HOLD_SINGLES", "true").lower() == "true"
AGGREGATION_FLUSH_INTERVAL_SECONDS = int(os.getenv("AGGREGATION_FLUSH_INTERVAL_SECONDS", "30"))
COOLDOWN_HOURS = int(os.getenv("COOLDOWN_HOURS", "1"))
MAX_ALERTS_PER_WALLET_PER_HOUR = int(os.getenv("MAX_ALERTS_PER_WALLET_PER_HOUR", "10"))

# Price cache
PRICE_CACHE_TTL_SECONDS = int(os.getenv("PRICE_CACHE_TTL_SECONDS", "120"))
DEX_TIMEOUT_SECONDS = float(os.getenv("DEX_TIMEOUT_SECONDS", "5"))
DEX_FAILURE_COOLDOWN_SECONDS = int(os.getenv("DEX_FAILURE_COOLDOWN_SECONDS", "30"))



def alchemy_url(chain: str) -> str:
    """Alchemy JSON-RPC URL for a registered chain (also serves alchemy_getAssetTransfers)."""
    return f"https://{chains.alchemy_network(chain)}.g.alchemy.com/v2/{ALCHEMY_API_KEY}"


def rpc_url_override(chain: str) -> str:
    """RPC_URL_<SLUG> (e.g. RPC_URL_BSC): optional plain JSON-RPC endpoint replacing Alchemy for that chain."""
    return os.getenv(f"RPC_URL_{chain.upper()}", "").strip()


def rpc_url(chain: str) -> str:
    """Endpoint for plain JSON-RPC calls (eth_getTransactionByHash): the override if set, else Alchemy, else ''."""
    return rpc_url_override(chain) or (alchemy_url(chain) if ALCHEMY_API_KEY else "")

# Outcome tracking (price 1h / 24h / 7d after each signal) and /report
OUTCOME_TRACKING_ENABLED = os.getenv("OUTCOME_TRACKING_ENABLED", "true").lower() == "true"
OUTCOME_SCAN_INTERVAL_SECONDS = int(os.getenv("OUTCOME_SCAN_INTERVAL_SECONDS", "60"))
REPORT_WIN_THRESHOLD_PCT = float(os.getenv("REPORT_WIN_THRESHOLD_PCT", "1.0"))

# Block-explorer history backfill, run when a wallet is added with /add. Etherscan API V2 is one endpoint and one key
# for all its chains (selected with `chainid`); the old per-chain Etherscan/Arbiscan/BscScan V1 APIs are deprecated.
# NOTE: Etherscan's free plan does not cover every chain (BNB Smart Chain currently needs a paid plan).
ETHERSCAN_API_KEY = _env_optional_secret("ETHERSCAN_API_KEY")
EXPLORER_API_URL = os.getenv("EXPLORER_API_URL", "https://api.etherscan.io/v2/api")
EXPLORER_CALLS_PER_SECOND = float(os.getenv("EXPLORER_CALLS_PER_SECOND", "3"))   # free tier allows 3/s
BACKFILL_DAYS = int(os.getenv("BACKFILL_DAYS", "180"))                           # 0 = the wallet's whole history
BACKFILL_MAX_PAGES = int(os.getenv("BACKFILL_MAX_PAGES", "30"))                  # x1000 transfers; guards huge wallets


def explorer_url(chain: str) -> str:
    """EXPLORER_URL_<CHAIN> replaces the Etherscan V2 endpoint for one chain (any Etherscan-compatible API)."""
    return os.getenv(f"EXPLORER_URL_{chain.upper()}", "").strip() or EXPLORER_API_URL


def explorer_configured(chain: str) -> bool:
    """History backfill needs the Etherscan key, or a per-chain explorer URL of your own."""
    return bool(ETHERSCAN_API_KEY) or bool(os.getenv(f"EXPLORER_URL_{chain.upper()}", "").strip())


# Prometheus /metrics. If METRICS_TOKEN is set, scrapers must send "Authorization: Bearer <token>".
METRICS_ENABLED = os.getenv("METRICS_ENABLED", "true").lower() == "true"
METRICS_TOKEN = _env_optional_secret("METRICS_TOKEN")

# Mempool listener (python -m mempool.stream): Alchemy WebSocket -> noise filters -> Redis pub/sub.
# Separate process from the webhook backend; it does not need the Telegram / webhook settings above.
MEMPOOL_WS_URL = _env_raw("MEMPOOL_WS_URL")  # default: wss://eth-mainnet.g.alchemy.com/v2/<ALCHEMY_API_KEY>
MEMPOOL_CHAIN = os.getenv("MEMPOOL_CHAIN", "ethereum")
MEMPOOL_ROUTERS = [a.strip().lower() for a in os.getenv(
    "MEMPOOL_ROUTERS",
    "0x7a250d5630b4cf539739df2c5dacb4c659f2488d,"   # Uniswap V2 Router02
    "0xd9e1ce17f2641f24ae83637ab66a2cca9c378b9f",   # SushiSwap Router
).split(",") if a.strip()]
REDIS_URL = _env_raw("REDIS_URL")
MEMPOOL_CHANNEL = os.getenv("MEMPOOL_CHANNEL", "whale:mempool:swaps")
MEMPOOL_WORKERS = int(os.getenv("MEMPOOL_WORKERS", "4"))
MEMPOOL_QUEUE_SIZE = int(os.getenv("MEMPOOL_QUEUE_SIZE", "20000"))
PINGPONG_MAX_BLOCKS = int(os.getenv("PINGPONG_MAX_BLOCKS", "5"))
PINGPONG_STRIKES_TO_BAN = int(os.getenv("PINGPONG_STRIKES_TO_BAN", "2"))
PINGPONG_BAN_HOURS = float(os.getenv("PINGPONG_BAN_HOURS", "24"))
# Observation buffer: hold pending buys this many blocks before publishing, so a ping-pong round trip is dropped
# whole. Empty = PINGPONG_MAX_BLOCKS + 1 (the minimum that closes the leak); 0 = publish buys immediately.
MEMPOOL_HOLD_BLOCKS = int(os.getenv("MEMPOOL_HOLD_BLOCKS")) if os.getenv("MEMPOOL_HOLD_BLOCKS", "").strip() else None
# At release time, publish a held buy only if it is mined and succeeded (eth_getTransactionReceipt).
MEMPOOL_CONFIRM_BEFORE_PUBLISH = os.getenv("MEMPOOL_CONFIRM_BEFORE_PUBLISH", "true").lower() == "true"

# Operations
PAPER_MODE = os.getenv("PAPER_MODE", "false").lower() == "true"


def collect_config_errors() -> list:
    errors = []

    if _missing(TELEGRAM_TOKEN):
        errors.append("TELEGRAM_TOKEN (or TELEGRAM_BOT_TOKEN) is not set")
    if not ALLOWED_CHAT_IDS:
        errors.append("ALLOWED_CHAT_IDS is not set (comma-separated chat ids)")

    if _WEBHOOKS_ERROR:
        errors.append(f"WEBHOOKS_JSON is not valid JSON: {_WEBHOOKS_ERROR}")
    elif _WEBHOOKS_SHAPE_ERROR:
        errors.append(f"WEBHOOKS_JSON has the wrong shape: {_WEBHOOKS_SHAPE_ERROR}")
    elif not WEBHOOKS:
        errors.append("WEBHOOKS_JSON is not set (per-chain Alchemy webhook id + signing key)")
    for chain, hook in WEBHOOKS.items():
        spec = chains.get_chain(chain)
        if spec is None:
            errors.append(f"WEBHOOKS_JSON chain '{chain}' is not in the chain registry (known: {', '.join(chains.CHAINS)})")
        else:  # an enabled chain must be fully described: no half-configured network ever starts
            errors += [f"chain '{chain}' is incompletely defined in chains.py: {p}" for p in chains.validate_chain(spec)]
            custom_explorer = os.getenv(f"EXPLORER_URL_{chain.upper()}", "").strip()
            if custom_explorer and not custom_explorer.startswith(("http://", "https://")):
                errors.append(f"EXPLORER_URL_{chain.upper()} must be an http(s) URL")
            override = rpc_url_override(chain)
            if override and not override.startswith(("http://", "https://")):
                errors.append(f"RPC_URL_{chain.upper()} must be an http(s) URL")
        if not isinstance(hook, dict) or (_missing(hook.get("signing_key", "")) and _missing(ALCHEMY_SIGNING_KEY)):
            errors.append(f"WEBHOOKS_JSON['{chain}'].signing_key (the Alchemy webhook secret) is missing")
        if not isinstance(hook, dict) or _missing(hook.get("id", "")):
            errors.append(f"WEBHOOKS_JSON['{chain}'].id (the Alchemy webhook id) is missing")

    if _missing(ALCHEMY_API_KEY) and _missing(RPC_URL):
        errors.append("No RPC access: set ALCHEMY_API_KEY (or RPC_URL)")
    if DATABASE_URL:
        upper_db = DATABASE_URL.upper()
        if any(tok in upper_db for tok in ("[YOUR-", "<PASSWORD>", "<PROJECT-REF>", "YOUR_PASSWORD", "CHANGEME")):
            errors.append("DATABASE_URL still contains a [YOUR-...] placeholder: put the real Supabase password in")
        elif not DATABASE_URL.startswith(("postgresql://", "postgres://", "postgresql+asyncpg://", "sqlite")):
            errors.append("DATABASE_URL must start with postgresql:// (or leave it empty to use the SQLite file)")
    if BACKFILL_DAYS < 0:
        errors.append("BACKFILL_DAYS must be 0 (all history) or a positive number of days")
    if CONSENSUS_MIN_WALLETS < 2:
        errors.append("CONSENSUS_MIN_WALLETS must be at least 2 (one wallet is not a consensus)")
    if WINDOW_SIZE_MINUTES < 1:
        errors.append("WINDOW_SIZE_MINUTES must be at least 1")
    if _missing(ALCHEMY_AUTH_TOKEN):
        errors.append("ALCHEMY_AUTH_TOKEN is not set (needed to add/remove webhook addresses)")

    return errors


def validate_config() -> None:
    """Fail fast: log every problem, then exit the process (SystemExit, code 1)."""
    import logging
    log = logging.getLogger("config")

    errors = collect_config_errors()
    if not errors:
        missing = [c for c in WEBHOOKS if not explorer_configured(c)]
        if missing:
            log.warning("Wallet history backfill is unavailable for %s: set ETHERSCAN_API_KEY (or EXPLORER_URL_<CHAIN>). "
                        "/add will refuse these chains until then.", ", ".join(missing))
        if METRICS_ENABLED and not METRICS_TOKEN:
            log.warning("METRICS_ENABLED=true but METRICS_TOKEN is empty: /metrics is open to anyone who can reach "
                        "this port. Set METRICS_TOKEN (e.g. `openssl rand -hex 32`) and never proxy /metrics publicly.")
        return

    log.critical("Refusing to start: %d configuration problem(s):", len(errors))
    for e in errors:
        log.critical("  - %s", e)
    log.critical("Fix your .env (see .env.example) and restart.")
    raise SystemExit(1)
