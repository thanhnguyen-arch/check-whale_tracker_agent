"""Database facade composing `DatabaseConnection` with cohesive domain repositories."""
from typing import Any

from whale_tracker.db.connection import DatabaseConnection, POOL_MAX_SIZE, POOL_MIN_SIZE
from whale_tracker.db.repositories import (
    ConsensusRepository,
    EventRepository,
    OutcomeRepository,
    SignalRepository,
    TokenRepository,
    TradeRepository,
    WalletFlagRepository,
    WalletMetricsRepository,
    WalletRepository,
)


class Database(DatabaseConnection):
    """Unified database facade: owns the pooled connection and exposes domain repositories.

    Repositories are accessible directly (`db.wallets`, `db.events`, `db.trades`, `db.signals`,
    `db.outcomes`, `db.consensus`, `db.tokens`, `db.wallet_flags`, `db.wallet_metrics`) and all
    existing top-level methods delegate to the corresponding repository unchanged.
    """

    def __init__(
        self,
        url: str = "whale_tracker.db",
        *,
        min_size: int = POOL_MIN_SIZE,
        max_size: int = POOL_MAX_SIZE,
    ):
        super().__init__(url, min_size=min_size, max_size=max_size)
        self.wallets = WalletRepository(self)
        self.wallet_flags = WalletFlagRepository(self)
        self.wallet_metrics = WalletMetricsRepository(self)
        self.events = EventRepository(self)
        self.trades = TradeRepository(self)
        self.signals = SignalRepository(self)
        self.outcomes = OutcomeRepository(self)
        self.consensus = ConsensusRepository(self)
        self.tokens = TokenRepository(self)

    # --- WalletRepository delegates
    async def add_wallet(self, *args: Any, **kwargs: Any):
        return await self.wallets.add_wallet(*args, **kwargs)

    async def get_wallet(self, *args: Any, **kwargs: Any):
        return await self.wallets.get_wallet(*args, **kwargs)

    async def set_wallet_label(self, *args: Any, **kwargs: Any):
        return await self.wallets.set_wallet_label(*args, **kwargs)

    async def get_wallets_by_address(self, *args: Any, **kwargs: Any):
        return await self.wallets.get_wallets_by_address(*args, **kwargs)

    async def get_wallet_by_id(self, *args: Any, **kwargs: Any):
        return await self.wallets.get_wallet_by_id(*args, **kwargs)

    async def update_wallet_score(self, *args: Any, **kwargs: Any):
        return await self.wallets.update_wallet_score(*args, **kwargs)

    async def set_wallet_status(self, *args: Any, **kwargs: Any):
        return await self.wallets.set_wallet_status(*args, **kwargs)

    async def get_watchlist(self, *args: Any, **kwargs: Any):
        return await self.wallets.get_watchlist(*args, **kwargs)

    async def get_wallet_for_update(self, *args: Any, **kwargs: Any):
        return await self.wallets.get_wallet_for_update(*args, **kwargs)

    async def get_wallet_by_address_for_update(self, *args: Any, **kwargs: Any):
        return await self.wallets.get_wallet_by_address_for_update(*args, **kwargs)

    # --- WalletFlagRepository delegates
    async def upsert_wallet_flag(self, *args: Any, **kwargs: Any):
        return await self.wallet_flags.upsert_wallet_flag(*args, **kwargs)

    async def get_flagged_addresses(self, *args: Any, **kwargs: Any):
        return await self.wallet_flags.get_flagged_addresses(*args, **kwargs)

    # --- WalletMetricsRepository delegates
    async def get_wallet_metrics_for_update(self, *args: Any, **kwargs: Any):
        return await self.wallet_metrics.get_wallet_metrics_for_update(*args, **kwargs)

    async def upsert_wallet_metrics(self, *args: Any, **kwargs: Any):
        return await self.wallet_metrics.upsert_wallet_metrics(*args, **kwargs)

    async def get_wallet_metrics(self, *args: Any, **kwargs: Any):
        return await self.wallet_metrics.get_wallet_metrics(*args, **kwargs)

    async def get_wallet_overview(self, *args: Any, **kwargs: Any):
        return await self.wallet_metrics.get_wallet_overview(*args, **kwargs)

    # --- EventRepository delegates
    async def save_raw_event(self, *args: Any, **kwargs: Any):
        return await self.events.save_raw_event(*args, **kwargs)

    async def claim_pending_raw_events(self, *args: Any, **kwargs: Any):
        return await self.events.claim_pending_raw_events(*args, **kwargs)

    async def get_queue_stats(self, *args: Any, **kwargs: Any):
        return await self.events.get_queue_stats(*args, **kwargs)

    async def count_unfinished_raw_events(self, *args: Any, **kwargs: Any):
        return await self.events.count_unfinished_raw_events(*args, **kwargs)

    async def set_raw_event_tx_hash(self, *args: Any, **kwargs: Any):
        return await self.events.set_raw_event_tx_hash(*args, **kwargs)

    async def mark_raw_event(self, *args: Any, **kwargs: Any):
        return await self.events.mark_raw_event(*args, **kwargs)

    # --- TradeRepository delegates
    async def save_transfers(self, *args: Any, **kwargs: Any):
        return await self.trades.save_transfers(*args, **kwargs)

    async def get_wallet_trades_for_update(self, *args: Any, **kwargs: Any):
        return await self.trades.get_wallet_trades_for_update(*args, **kwargs)

    async def save_trade(self, *args: Any, **kwargs: Any):
        return await self.trades.save_trade(*args, **kwargs)

    async def save_trades_batch(self, *args: Any, **kwargs: Any):
        return await self.trades.save_trades_batch(*args, **kwargs)

    async def set_opening_balances_batch(self, *args: Any, **kwargs: Any):
        return await self.trades.set_opening_balances_batch(*args, **kwargs)

    async def get_wallet_trades(self, *args: Any, **kwargs: Any):
        return await self.trades.get_wallet_trades(*args, **kwargs)

    async def set_opening_balance(self, *args: Any, **kwargs: Any):
        return await self.trades.set_opening_balance(*args, **kwargs)

    async def get_token_decimals(self, *args: Any, **kwargs: Any):
        return await self.trades.get_token_decimals(*args, **kwargs)

    # --- SignalRepository delegates
    async def get_recent_signals(self, *args: Any, **kwargs: Any):
        return await self.signals.get_recent_signals(*args, **kwargs)

    async def save_signal(self, *args: Any, **kwargs: Any):
        return await self.signals.save_signal(*args, **kwargs)

    async def count_recent_signals(self, *args: Any, **kwargs: Any):
        return await self.signals.count_recent_signals(*args, **kwargs)

    async def set_signal_state(self, *args: Any, **kwargs: Any):
        return await self.signals.set_signal_state(*args, **kwargs)

    async def get_report_rows(self, *args: Any, **kwargs: Any):
        return await self.signals.get_report_rows(*args, **kwargs)

    # --- OutcomeRepository delegates
    async def upsert_signal_outcome(self, *args: Any, **kwargs: Any):
        return await self.outcomes.upsert_signal_outcome(*args, **kwargs)

    async def get_due_outcomes(self, *args: Any, **kwargs: Any):
        return await self.outcomes.get_due_outcomes(*args, **kwargs)

    async def record_outcome(self, *args: Any, **kwargs: Any):
        return await self.outcomes.record_outcome(*args, **kwargs)

    # --- ConsensusRepository delegates
    async def get_recent_consensus(self, *args: Any, **kwargs: Any):
        return await self.consensus.get_recent_consensus(*args, **kwargs)

    async def get_window_signals(self, *args: Any, **kwargs: Any):
        return await self.consensus.get_window_signals(*args, **kwargs)

    async def claim_signals(self, *args: Any, **kwargs: Any):
        return await self.consensus.claim_signals(*args, **kwargs)

    async def claim_expired_held(self, *args: Any, **kwargs: Any):
        return await self.consensus.claim_expired_held(*args, **kwargs)

    async def latest_consensus(self, *args: Any, **kwargs: Any):
        return await self.consensus.latest_consensus(*args, **kwargs)

    async def save_consensus_alert(self, *args: Any, **kwargs: Any):
        return await self.consensus.save_consensus_alert(*args, **kwargs)

    async def load_aggregation_windows_batch(self, *args: Any, **kwargs: Any):
        return await self.consensus.load_aggregation_windows_batch(*args, **kwargs)

    async def apply_aggregation_decisions_batch(self, *args: Any, **kwargs: Any):
        return await self.consensus.apply_aggregation_decisions_batch(*args, **kwargs)

    # --- TokenRepository delegates
    async def save_token(self, *args: Any, **kwargs: Any):
        return await self.tokens.save_token(*args, **kwargs)

    async def get_token(self, *args: Any, **kwargs: Any):
        return await self.tokens.get_token(*args, **kwargs)

    async def upsert_label(self, *args: Any, **kwargs: Any):
        return await self.tokens.upsert_label(*args, **kwargs)
