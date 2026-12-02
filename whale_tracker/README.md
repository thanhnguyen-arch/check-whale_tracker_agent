# Whale Tracker - Python Utilities

Extracted and adapted utilities from Copin AI Research for the Whale Tracker project. Generic patterns (Telegram bot, LLM integration, database) without Copin-specific code.

## Files

- **database.py** - SQLite wrapper matching the schema from Kế hoạch_Whale_Tracker.docx (Lớp 6)
  - Tables: wallets, wallet_stats, trades, signals, raw_events, tokens, address_labels
  - Context manager for connections with WAL mode enabled
  - Methods for wallet, trade, signal, and token operations

- **config.py** - Configuration loader
  - Reads .env file for secrets
  - Validates required keys at startup
  - Settings: Telegram token, chat IDs whitelist, Alchemy keys, OpenAI key, thresholds

- **telegram_bot.py** - Telegram bot with command handlers
  - Commands: /status, /watchlist, /add, /remove, /mute, /report
  - Whitelist check (only allowed chat_ids can use bot)
  - send_alert() helper with rate-limit retry and chunking (4096 char limit)
  - Async/await with AIORateLimiter

- **llm.py** - LLM integration (OpenAI)
  - Single non-streaming call for signal interpretation
  - 10-second timeout with template fallback
  - Takes precomputed signal data (no database queries)
  - Returns short message suitable for Telegram

- **.env.example** - Template for environment configuration

- **requirements.txt** - Python dependencies

## Setup

1. Copy files to your project directory:
```bash
cp -r whale_tracker/ /path/to/your/project/
```

2. Install dependencies:
```bash
pip install -r whale_tracker/requirements.txt
```

3. Configure environment:
```bash
cp whale_tracker/.env.example whale_tracker/.env
# Edit .env with your keys and tokens
```

4. Validate configuration:
```python
import whale_tracker.config as config
config.validate_config()
```

5. Initialize database:
```python
from whale_tracker.database import Database
db = Database("whale_tracker.db")
# Tables are auto-created
```

## Usage Examples

### Add and track a wallet
```python
from whale_tracker.database import Database

db = Database()
wallet_id = db.add_wallet(
    address="0x1234567890abcdef...",
    chain="ethereum",
    label="Whale_001"
)
db.update_wallet_score(wallet_id, score=85.5)
```

### Save a trade signal
```python
trade_id = db.save_trade(
    tx_hash="0xabc...",
    chain="ethereum",
    wallet_addr="0x1234...",
    trade_type="swap",
    token_in="USDC",
    token_out="ETH",
    amount_in="100000",
    amount_out="50",
    price_usd=2000,
    value_usd=100000,
    timestamp=datetime.now()
)

signal_id = db.save_signal(
    wallet_id=1,
    trade_id=trade_id,
    signal_type="whale_buy",
    score=8.5,
    level="high",
    message="Large ETH buy detected"
)
```

### Send Telegram alert
```python
from telegram_bot import send_alert
from telegram.ext import CallbackContext

# In an async context:
await send_alert(context, message="<b>🔴 WHALE ALERT</b>\n...", level="high")
```

### Interpret signal with LLM
```python
from llm import interpret_signal
import asyncio

signal_data = {
    "wallet_address": "0x1234...",
    "token_name": "ETH",
    "trade_type": "swap",
    "amount_usd": 250000,
    "buy_count_7d": 5,
    "sell_count_7d": 2,
    "win_rate": 0.72
}

interpretation = asyncio.run(interpret_signal(signal_data))
print(interpretation)  # "🔄 Whale swapping $250,000 USD of ETH..."
```

## What's NOT included

- Alchemy webhook receiver (handled separately in FastAPI)
- Transaction classification logic
- Price fetching from DEX/CCXT
- Wallet scoring algorithm
- Perp data from Hyperliquid/Copin

These are project-specific and beyond the scope of generic utilities.

## Integration with Whale Tracker

These files provide:
- **Lớp 6** (Storage): database.py with full schema
- **Lớp 7** (Telegram): telegram_bot.py with send_alert() and commands
- **Lớp 5** (AI): llm.py for signal interpretation with fallback

Still needed (refer to Kế hoạch_Whale_Tracker.docx):
- Lớp 0: Wallet selection and scoring
- Lớp 1: Webhook intake and signature verification
- Lớp 2: Transfer normalization and classification
- Lớp 3: Token pricing (stablecoin → swap → CCXT → DEX)
- Lớp 4: Filter and scoring (code)
- Lớp 8: Price tracking (post-signal follow-up)
- Lớp 9: Operations (heartbeat, backup, self-restart)

## Notes

- All code is async-friendly (use asyncio)
- Database uses PRAGMA journal_mode=WAL for concurrent read/write
- Telegram rate limits are handled with AIORateLimiter
- LLM calls timeout gracefully with template fallback
- No external API calls except Telegram and OpenAI
