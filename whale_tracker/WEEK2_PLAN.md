# Week 2: Normalization & Pricing (Lớp 2 & 3)

## Goal
Transform raw Alchemy webhook payloads into classified, priced trades.

**Input:** raw_events (pending)  
**Output:** trades table with USD prices + classification

## Data Flow

```
raw_events.payload (ADDRESS_ACTIVITY)
    ↓
[normalizer.py] → transfers (dedupe)
    ↓
[netflow.py] → group by tx, compute per-wallet in/out
    ↓
[classifier.py] → label as swap/deposit/withdraw/bridge/other
    ↓
[labels.py] → lookup address labels (exchange, router, etc)
    ↓
[token_meta.py] → get decimals, symbol (cache + fallback web3)
    ↓
[pricing/service.py] → compute USD value
    ├─ stablecoin → $1
    ├─ swap-implied → price from the swap itself
    ├─ CCXT → Binance/Bybit
    └─ DEX API → DexScreener/GeckoTerminal
    ↓
[orchestrator.py] → save_trade to DB
    ↓
raw_events.status = 'done'
```

## Files to Build

### Core (7 files)
1. **models.py** - Dataclasses for each stage
2. **pipeline/normalizer.py** - Parse Alchemy transfers
3. **pipeline/netflow.py** - Group by tx, compute flows
4. **pipeline/classifier.py** - Classify trade type
5. **pipeline/labels.py** - Address label lookup
6. **pipeline/token_meta.py** - Token metadata cache
7. **pipeline/orchestrator.py** - Orchestrate pipeline

### Pricing (4 files)
8. **pricing/service.py** - Pricing chain of responsibility
9. **pricing/stable.py** - Stablecoin pricing
10. **pricing/swap_implied.py** - Price from swap
11. **pricing/dex.py** - DEX API (DexScreener)

### CCXT (optional in Week 2)
12. **pricing/ccxt_pricer.py** - Binance/Bybit prices

### Data & Scripts (2 files)
13. **data/labels_seed.json** - Initial exchange/router labels
14. **scripts/replay_raw.py** - Reprocess raw events after fixes

### Integration
15. **ingest/worker.py** - Update to call orchestrator

## Dataclasses (models.py)

```python
@dataclass
class NormalizedTransfer:
    chain: str
    tx_hash: str
    log_index: int
    from_addr: str
    to_addr: str
    token: str  # contract addr
    amount: str
    decimals: int
    block: int
    ts: datetime

@dataclass
class TradeCandidate:
    chain: str
    tx_hash: str
    wallet: str
    trade_type: str  # swap, deposit, withdraw, bridge, other
    side: str  # buy, sell, none
    token_in: str
    token_out: str
    amount_in: str
    amount_out: str
    counterparty_label: str | None
    ts: datetime

@dataclass
class PricedTrade:
    chain: str
    tx_hash: str
    wallet: str
    trade_type: str
    side: str
    token_in: str
    token_out: str
    amount_in: str
    amount_out: str
    price_usd: float
    value_usd: float
    price_source: str
    liquidity_usd: float | None
    confidence: str  # none, low, medium, high
    ts: datetime
```

## Key Decisions

1. **Dedupe on (chain, tx_hash, log_index)** - Handles retries, reorgs
2. **log_index synthesis** - External TX: -1, Internal: -(2+i)
3. **Lowercase addresses on write** - Prevent duplicate wallets
4. **Price cache 60s TTL** - Avoid rate-limiting
5. **Alert on first threshold cross** - Don't delay for aggregation
6. **Gom lệnh in signals layer** - Not here

## Estimated Work
- Models: 30 min
- Normalizer: 1h (parse Alchemy format)
- Netflow: 1.5h (group, compute flows)
- Classifier: 1.5h (detect trade type)
- Labels: 30 min (simple lookup)
- Token meta: 30 min (cache + web3)
- Pricing: 2h (4 sources)
- Orchestrator: 30 min (glue)
- Testing: 1h

**Total: ~9 hours of work**

## Testing Strategy
1. Use real Alchemy payloads from Week 1 (captured fixtures)
2. Test each stage independently with unit tests
3. Test full pipeline with integration test
4. Verify dedupe (replay raw events → same trades)
5. Verify pricing (known token prices)

## Blockers
- Need real Alchemy payloads (from Week 1 live run)
- Need DexScreener API rate limits info
- Need Web3.py for decimals/symbol (slow?)

## Success Criteria
- ✓ Parse 10+ real Alchemy payloads without crashes
- ✓ Classify trades correctly (visual inspection)
- ✓ Compute USD prices for each trade
- ✓ Dedupe: replay same raw_event → same trade
- ✓ All trades in DB with correct schema
