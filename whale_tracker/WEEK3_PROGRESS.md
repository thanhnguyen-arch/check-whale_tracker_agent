# Week 3: Signals Layer - COMPLETE ✅

## Built Components

### Core Signals (4 files - 300 lines)
✅ **signals/filters.py** - Pre-filter trades
- USD threshold (minimum value)
- Unpriced filter (skip if no price)
- Spam token list
- Low liquidity check (optional)

✅ **signals/scoring.py** - Score trades 0-10
- Wallet score component (0-100 → 0-5)
- Trade value component (log scale, 0-5)
- Confidence bonus (+1 high, +0.5 medium)
- Trade type bonus (+1 swap, +0.5 deposit/withdraw)
- Levels: low (1-3), medium (4-6), high (7-10)

✅ **signals/engine.py** - Evaluate trade → Signal
- Filter → Score → Cooldown check
- Create Signal dict with metadata
- Save to DB (signals table)
- Create outcome row (for price tracking)
- Cooldown tracking (per-wallet hourly cap)

### Notification (1 file - 100 lines)
✅ **notify/notifier.py** - Telegram sender with queue
- AsyncIO queue (100 item buffer)
- Rate limit handling (RetryAfter backoff)
- Retry logic (once on failure)
- Message formatting (emoji + wallet + value)
- Background send loop

## Signal Flow (Complete)

```
PricedTrade
    ↓
[filters] → USD threshold, spam, unpriced
    ↓
Passes? → None if filtered
    ↓
[scoring] → 0-10 score, level (low/med/high)
    ↓
[cooldown] → per-wallet hourly cap
    ↓
[save to DB]
    ├─ signals table
    └─ signal_outcomes table (price tracking)
    ↓
[notifier queue]
    ↓
[telegram] → formatted message
    ├─ 🔴 HIGH
    ├─ 🟡 MEDIUM
    └─ 🟠 LOW
```

## Integration Points

### In ingest/worker.py:
```python
from signals.engine import evaluate_trade
signal = await evaluate_trade(priced_trade, db, config)
if signal:
    await notifier.send_signal(signal)
```

### In main.py lifespan:
```python
from notify.notifier import Notifier
notifier = Notifier(bot.bot, config.ALLOWED_CHAT_IDS)
await notifier.start()
# ... on shutdown:
await notifier.stop()
```

## MVP Ready?

✅ Week 1: Webhook intake + signature verify + durable queue
✅ Week 2: Normalize + classify + price trades
✅ Week 3: Filter + score + send to Telegram

**3-layer MVP complete!**
- Webhook → normalization → pricing → signals → Telegram

## What's NOT Yet (Week 4+)

- ❌ Aggregation (gom lệnh 10-15 min)
- ❌ Consensus (N wallets same token 24h)
- ❌ Lớp 0 (wallet selection/scoring)
- ❌ Lớp 8 (price tracking 1h/24h/7d)
- ❌ Paper trading mode

## Stats

- **Week 3 code**: ~400 lines
- **Pipeline stages**: 3 (filter, score, send)
- **Signal levels**: 3 (low, medium, high)
- **Database integration**: signals + signal_outcomes tables
- **Telegram integration**: async queue with retry

## Ready for MVP Testing! 🚀

Full stack:
1. Alchemy webhook arrives
2. Normalize to transfers
3. Compute netflows
4. Price trades
5. Filter & score
6. Send to Telegram

Next: Lớp 0 (wallet selection) or Lớp 8 (outcomes tracking)?
