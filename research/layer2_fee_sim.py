"""Layer-2 dynamic fee-tier, account-balance, and rolling 30-day volume tracker.

Models the public Kraken Pro spot fee schedule (candidate public schedule from
https://www.kraken.com/pro/fees; actual account eligibility, regional rules,
and custom rebates remain unverified until live account validation).

Fee tier is determined by `max(rolling_30d_volume_usd, assets_on_platform_usd)`.
"""
import math
from collections import deque
from dataclasses import dataclass
from typing import Deque, List, Optional, Sequence, Tuple

THIRTY_DAYS_NS = 30 * 86_400 * 1_000_000_000
NS_PER_DAY = 86_400 * 1_000_000_000


def annualized_return_pct(
    net_return_pct: float,
    duration_days: float,
    compounded: bool = True,
) -> float:
    """Annualize a percentage return over `duration_days` (365-day year)."""
    if duration_days <= 0.0:
        return 0.0
    r = net_return_pct / 100.0
    if not compounded:
        return 100.0 * r * (365.0 / duration_days)
    if 1.0 + r <= 0.0:
        return -100.0
    return 100.0 * ((1.0 + r) ** (365.0 / duration_days) - 1.0)


def annualized_sharpe(
    period_returns: Sequence[float],
    periods_per_year: float = 4.0 * 365.0,
) -> float:
    """Compute sample annualized Sharpe ratio from per-period fractional returns."""
    n = len(period_returns)
    if n < 2 or periods_per_year <= 0.0:
        return 0.0
    mean_r = sum(period_returns) / n
    var_r = sum((r - mean_r) ** 2 for r in period_returns) / (n - 1)
    if var_r <= 1e-24:
        return 0.0
    return (mean_r / math.sqrt(var_r)) * math.sqrt(periods_per_year)


@dataclass(frozen=True)
class FeeTier:
    name: str
    min_usd: float
    maker_bps: float
    taker_bps: float


# Candidate public Kraken Pro spot fee schedule (maker/taker in basis points; 1% = 100 bps).
KRAKEN_PRO_SPOT_TIERS: Tuple[FeeTier, ...] = (
    FeeTier("Tier 1", 0.0, 40.0, 80.0),
    FeeTier("Tier 2", 2_500.0, 30.0, 60.0),
    FeeTier("Tier 3", 10_000.0, 22.0, 38.0),
    FeeTier("Tier 4", 25_000.0, 20.0, 35.0),
    FeeTier("Tier 5", 50_000.0, 15.0, 30.0),
    FeeTier("Tier 6", 100_000.0, 12.0, 25.0),
    FeeTier("Tier 7", 250_000.0, 10.0, 22.0),
    FeeTier("Tier 8", 500_000.0, 8.0, 20.0),
    FeeTier("Tier 9", 1_000_000.0, 6.0, 18.0),
    FeeTier("Tier 10", 2_500_000.0, 4.0, 15.0),
    FeeTier("Tier 11", 5_000_000.0, 2.0, 12.0),
    FeeTier("Tier 12", 10_000_000.0, 0.0, 10.0),
    FeeTier("Pro 1", 50_000_000.0, 0.0, 9.0),
    FeeTier("Pro 2", 100_000_000.0, 0.0, 8.0),
    FeeTier("Pro 3", 250_000_000.0, 0.0, 7.0),
    FeeTier("Pro 4", 400_000_000.0, 0.0, 6.0),
    FeeTier("Pro 5", 500_000_000.0, 0.0, 5.0),
)


def lookup_tier(
    rolling_30d_volume_usd: float,
    assets_on_platform_usd: float = 0.0,
    tiers: Tuple[FeeTier, ...] = KRAKEN_PRO_SPOT_TIERS,
) -> FeeTier:
    """Return the most favorable fee tier for `max(30d_volume, assets_on_platform)`."""
    if rolling_30d_volume_usd < 0 or assets_on_platform_usd < 0:
        raise ValueError("Volume and assets_on_platform must be non-negative")
    basis = max(rolling_30d_volume_usd, assets_on_platform_usd)
    active = tiers[0]
    for tier in tiers:
        if basis >= tier.min_usd:
            active = tier
        else:
            break
    return active


class DynamicFeeAccount:
    """Tracks account equity, rolling 30-day traded volume, and live fee tier."""

    def __init__(
        self,
        initial_balance_usd: float,
        starting_30d_volume_usd: float = 0.0,
        tiers: Tuple[FeeTier, ...] = KRAKEN_PRO_SPOT_TIERS,
    ) -> None:
        if initial_balance_usd <= 0:
            raise ValueError("initial_balance_usd must be positive")
        if starting_30d_volume_usd < 0:
            raise ValueError("starting_30d_volume_usd must be non-negative")
        self.initial_balance_usd = float(initial_balance_usd)
        self.equity_usd = float(initial_balance_usd)
        self.peak_equity_usd = float(initial_balance_usd)
        self.max_drawdown_usd = 0.0
        self.starting_30d_volume_usd = float(starting_30d_volume_usd)
        self.tiers = tiers
        self._window: Deque[Tuple[int, float]] = deque()
        self._window_vol_usd = 0.0
        self.total_traded_usd = 0.0
        self.total_maker_usd = 0.0
        self.total_taker_usd = 0.0
        self.total_fees_usd = 0.0
        self.total_gross_pnl_usd = 0.0
        self.first_fill_ns: Optional[int] = None
        self.last_fill_ns: Optional[int] = None
        self.tier_history: List[Tuple[int, str]] = []

    def _expire(self, now_ns: int) -> None:
        cutoff = now_ns - THIRTY_DAYS_NS
        while self._window and self._window[0][0] < cutoff:
            _, old_vol = self._window.popleft()
            self._window_vol_usd = max(0.0, self._window_vol_usd - old_vol)

    @property
    def rolling_30d_volume_usd(self) -> float:
        return self.starting_30d_volume_usd + self._window_vol_usd

    def current_tier(self, now_ns: int = 0) -> FeeTier:
        if now_ns > 0:
            self._expire(now_ns)
        return lookup_tier(
            self.rolling_30d_volume_usd,
            max(self.equity_usd, 0.0),
            self.tiers,
        )

    def record_fill(
        self,
        ts_ns: int,
        notional_usd: float,
        is_maker: bool,
        gross_pnl_usd: float = 0.0,
    ) -> float:
        """Record a fill, charge fee at the active tier, update equity & 30d volume.

        Returns the fee charged in USD.
        """
        if notional_usd <= 0:
            raise ValueError("notional_usd must be positive")
        tier = self.current_tier(ts_ns)
        fee_bps = tier.maker_bps if is_maker else tier.taker_bps
        fee_usd = notional_usd * (fee_bps / 10_000.0)

        self._window.append((ts_ns, notional_usd))
        self._window_vol_usd += notional_usd
        self.total_traded_usd += notional_usd
        if is_maker:
            self.total_maker_usd += notional_usd
        else:
            self.total_taker_usd += notional_usd

        self.total_fees_usd += fee_usd
        self.total_gross_pnl_usd += gross_pnl_usd
        if self.first_fill_ns is None or ts_ns < self.first_fill_ns:
            self.first_fill_ns = ts_ns
        if self.last_fill_ns is None or ts_ns > self.last_fill_ns:
            self.last_fill_ns = ts_ns
        self.equity_usd += gross_pnl_usd - fee_usd
        if self.equity_usd > self.peak_equity_usd:
            self.peak_equity_usd = self.equity_usd
        dd = self.peak_equity_usd - self.equity_usd
        if dd > self.max_drawdown_usd:
            self.max_drawdown_usd = dd

        new_tier = self.current_tier(ts_ns)
        if not self.tier_history or self.tier_history[-1][1] != new_tier.name:
            self.tier_history.append((ts_ns, new_tier.name))
        return fee_usd

    def summary(
        self,
        duration_days: Optional[float] = None,
        period_returns: Optional[Sequence[float]] = None,
        periods_per_year: float = 4.0 * 365.0,
    ) -> dict:
        end_tier = self.current_tier()
        net_pnl = self.equity_usd - self.initial_balance_usd
        net_ret_pct = 100.0 * net_pnl / self.initial_balance_usd
        if duration_days is None and self.first_fill_ns is not None and self.last_fill_ns is not None:
            span_ns = self.last_fill_ns - self.first_fill_ns
            if span_ns > 0:
                duration_days = span_ns / NS_PER_DAY
        out = {
            "initial_balance_usd": round(self.initial_balance_usd, 2),
            "starting_30d_volume_usd": round(self.starting_30d_volume_usd, 2),
            "ending_equity_usd": round(self.equity_usd, 2),
            "total_traded_usd": round(self.total_traded_usd, 2),
            "ending_30d_volume_usd": round(self.rolling_30d_volume_usd, 2),
            "ending_tier": end_tier.name,
            "ending_maker_bps": end_tier.maker_bps,
            "ending_taker_bps": end_tier.taker_bps,
            "gross_pnl_usd": round(self.total_gross_pnl_usd, 2),
            "fees_usd": round(self.total_fees_usd, 2),
            "net_pnl_usd": round(net_pnl, 2),
            "net_return_pct": round(net_ret_pct, 3),
            "max_drawdown_usd": round(self.max_drawdown_usd, 2),
            "max_drawdown_pct": round(100.0 * self.max_drawdown_usd / self.initial_balance_usd, 3),
            "tier_transitions": len(self.tier_history),
        }
        if duration_days is not None and duration_days > 0.0:
            out["duration_days"] = round(duration_days, 3)
            out["annualized_return_simple_pct"] = round(
                annualized_return_pct(net_ret_pct, duration_days, compounded=False), 2
            )
            out["annualized_return_compounded_pct"] = round(
                annualized_return_pct(net_ret_pct, duration_days, compounded=True), 2
            )
        if period_returns is not None:
            out["annualized_sharpe"] = round(
                annualized_sharpe(period_returns, periods_per_year=periods_per_year), 3
            )
        return out
