#!/usr/bin/env python3
"""Example: plug a custom Python quoting model into the native Rust BacktestEngine.

Run after building the extension (`make py-build`):
    PYTHONPATH=rust/crates/bruit-py/python python3 rust/crates/bruit-py/examples/python_strategy_demo.py
"""

from pathlib import Path
import bruit_py as bp

REPO_ROOT = Path(__file__).resolve().parents[4]
FIXTURE = REPO_ROOT / "rust" / "fixtures" / "realism_poc_stream.jsonl.zst"


class ImbalanceAlphaQuoter:
    """Example researcher strategy combining L1 imbalance, async alpha, and inventory skew.

    In production research, replace `predict_fair_shift_bps` with an XGBoost,
    PyTorch, or ONNX Runtime model call while keeping L3 book reconstruction,
    FIFO queue tracking, cancel-race latency, fees, and risk in Rust.
    """

    def __init__(self, imb_weight_bps: float = 1.0, alpha_weight: float = 0.5) -> None:
        self.imb_weight_bps = imb_weight_bps
        self.alpha_weight = alpha_weight

    def predict_fair_shift_bps(self, state: bp.MarketState) -> float:
        return (
            self.imb_weight_bps * state.imbalance
            + self.alpha_weight * state.alpha_bps
            + state.reservation_shift_bps
        )

    def on_state(self, state: bp.MarketState) -> bp.QuoteAction:
        shift_px = state.mid_price * self.predict_fair_shift_bps(state) / 10_000.0
        half_spread = max(0.5 * (state.best_ask - state.best_bid), 0.1)
        bid_px = min(state.best_bid, state.mid_price + shift_px - half_spread)
        ask_px = max(state.best_ask, state.mid_price + shift_px + half_spread)
        return bp.QuoteAction.quote(bid_price=bid_px, ask_price=ask_px)


def main() -> None:
    risk = bp.RiskConfig(
        max_inventory_units=0.5,
        max_notional_usd=50_000.0,
        max_drawdown_usd=500.0,
        max_volatility_bps=25.0,
        inventory_skew_bps_per_unit=4.0,
        order_size_units=0.1,
    )
    account = bp.DynamicFeeAccount.kraken_pro(50_000.0, 9_950_000.0)
    latency = bp.LatencyModel.with_jitter(200_000, 25_000, seed=42)

    engine = bp.BacktestEngine(
        risk_config=risk,
        fee_account=account,
        latency=latency,
        fill_mode="fifo",
        callback_interval_ns=1_000_000,  # 1ms callback cadence
    )

    result = engine.run_jsonl(str(FIXTURE), ImbalanceAlphaQuoter())
    print(result)
    print(result.to_json())


if __name__ == "__main__":
    main()
