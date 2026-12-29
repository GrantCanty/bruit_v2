import json
import os
import struct
import tempfile
import unittest
from pathlib import Path

import bruit_py as bp

REPO_ROOT = Path(__file__).resolve().parents[4]
POC_FIXTURE = REPO_ROOT / "rust" / "fixtures" / "realism_poc_stream.jsonl.zst"
FIXED_PRICE_SCALE = 1_000_000_000


def _encode_dbn_header(dataset: str, schema: int, start_ns: int, end_ns: int) -> bytes:
    """Encode a minimal valid DBN v2 header matching bruit_core::databento."""
    body = bytearray()
    ds = dataset.encode("ascii")[:16]
    body.extend(ds + b"\x00" * (16 - len(ds)))
    body.extend(struct.pack("<H", schema))
    body.extend(struct.pack("<Q", start_ns))
    body.extend(struct.pack("<Q", end_ns))
    body.extend(struct.pack("<Q", 0))  # limit
    body.extend(b"\x00" * 16)
    header = bytearray(b"DBN")
    header.append(2)  # version
    header.extend(struct.pack("<I", len(body)))
    header.extend(body)
    return bytes(header)


def _pack_mbo(
    *,
    ts_event: int,
    ts_recv: int,
    order_id: int,
    price_fixed: int,
    size: int,
    action: bytes,
    side: bytes,
    flags: int = 0x80,
    instrument_id: int = 42,
    sequence: int = 1,
) -> bytes:
    """Encode exact 56-byte DBN MboMsg matching bruit_core::databento::encode_mbo_record."""
    buf = bytearray(56)
    buf[0] = 14
    buf[1] = 0xA0
    struct.pack_into("<H", buf, 2, 2)  # publisher_id
    struct.pack_into("<I", buf, 4, instrument_id)
    struct.pack_into("<Q", buf, 8, ts_event)
    struct.pack_into("<Q", buf, 16, order_id)
    struct.pack_into("<q", buf, 24, price_fixed)
    struct.pack_into("<I", buf, 32, size)
    buf[36] = flags
    buf[37] = 0  # channel_id
    buf[38] = action[0]
    buf[39] = side[0]
    struct.pack_into("<Q", buf, 40, ts_recv)
    struct.pack_into("<i", buf, 48, ts_recv - ts_event)
    struct.pack_into("<I", buf, 52, sequence)
    return bytes(buf)


class TestBruitPyBindings(unittest.TestCase):
    def test_latency_model_deterministic_jitter(self) -> None:
        z = bp.LatencyModel.zero()
        self.assertEqual(z.sample_ns(), 0)

        f = bp.LatencyModel.fixed(200_000)
        self.assertEqual(f.sample_ns(), 200_000)

        a = bp.LatencyModel.with_jitter(200_000, 25_000, seed=42)
        b = bp.LatencyModel.with_jitter(200_000, 25_000, seed=42)
        samples_a = [a.sample_ns() for _ in range(10)]
        samples_b = [b.sample_ns() for _ in range(10)]
        self.assertEqual(samples_a, samples_b)
        self.assertTrue(all(175_000 <= s <= 225_000 for s in samples_a))

    def test_dynamic_fee_account_multi_asset(self) -> None:
        # Crypto Kraken Pro tiers
        acct = bp.DynamicFeeAccount.kraken_pro(10_000.0, 0.0)
        tier0 = acct.current_tier(0)
        self.assertEqual(tier0["name"], "Tier 3")  # $10k AoP -> Tier 3
        fee = acct.record_fill_qty(1_000, 50_000.0, 0.5, True, 0.0)
        self.assertAlmostEqual(fee, 25_000.0 * (22.0 / 10_000.0), places=6)
        self.assertEqual(acct.current_tier(1_000)["name"], "Tier 4")  # $25k vol -> Tier 4

        # Equities per-share maker rebate + clearing
        eq = bp.DynamicFeeAccount.equities(100_000.0, -0.0020, 0.0030, 0.0002)
        maker_fee = eq.record_fill_qty(1_000, 150.0, 100.0, True, 0.0)
        self.assertAlmostEqual(maker_fee, -0.18, places=6)  # net rebate earned
        taker_fee = eq.record_fill_qty(2_000, 150.0, 100.0, False, 0.0)
        self.assertAlmostEqual(taker_fee, 0.32, places=6)

        # Futures per-contract
        fut = bp.DynamicFeeAccount.futures(100_000.0, 0.85, 0.85, 0.40)
        fut_fee = fut.record_fill_qty(1_000, 5_000.0, 2.0, True, 0.0)
        self.assertAlmostEqual(fut_fee, 2.50, places=6)

    def test_risk_manager_inventory_skew_and_halt(self) -> None:
        cfg = bp.RiskConfig(
            max_inventory_units=2.0,
            max_notional_usd=200_000.0,
            max_hold_ns=10_000_000_000,
            max_drawdown_usd=500.0,
            max_volatility_bps=30.0,
            inventory_skew_bps_per_unit=1.5,
            order_size_units=1.0,
        )
        rm = bp.RiskManager(cfg)
        dec = rm.evaluate(1_000, 50_000.0, 5.0)
        self.assertEqual(dec["decision"], "quote")
        self.assertTrue(dec["bid_allowed"])
        self.assertTrue(dec["ask_allowed"])
        self.assertAlmostEqual(dec["reservation_shift_bps"], 0.0)

        rm.on_fill("bid", 50_000.0, 1.0, 1_000, fee_usd=1.0)
        dec2 = rm.evaluate(2_000, 50_000.0, 5.0)
        self.assertEqual(dec2["decision"], "quote")
        self.assertAlmostEqual(dec2["reservation_shift_bps"], -1.5)

        rm.trigger_manual_halt()
        self.assertEqual(rm.halted, "manual_halt")
        self.assertEqual(rm.evaluate(3_000, 50_000.0, 5.0)["decision"], "halt")

    def test_quote_lifecycle_cancel_race_and_fifo(self) -> None:
        ql = bp.QuoteLifecycle("fifo", bp.LatencyModel.fixed(200_000))
        oid = ql.submit(1_000_000, "bid", 100.0, 1.0, queue_ahead=5.0)
        self.assertEqual(oid, 1)

        # Trade before live_at_ns does not fill
        self.assertIsNone(ql.on_trade(1_100_000, 99.0, 10.0))

        # Request cancel at 1_300_000 -> effective at 1_500_000
        self.assertTrue(ql.request_cancel(1_300_000))

        # Trade at 1_400_000 depletes queue -> lost cancel race!
        fill = ql.on_trade(1_400_000, 100.0, 6.0)
        self.assertIsNotNone(fill)
        assert fill is not None
        self.assertTrue(fill.lost_cancel_race)
        self.assertEqual(fill.side, "bid")
        self.assertAlmostEqual(fill.price, 100.0)

    def test_dbn_mbo_reader_book_and_backtest_engine(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dbn_path = os.path.join(tmp, "sample.dbn")
            data = bytearray(_encode_dbn_header("XNAS.ITCH", 1, 1_000_000, 10_000_000))
            px_bid = 150 * FIXED_PRICE_SCALE
            px_ask = 150 * FIXED_PRICE_SCALE + 10_000_000  # 150.01
            # Add bid & ask
            data.extend(
                _pack_mbo(
                    ts_event=1_000_000,
                    ts_recv=1_000_100,
                    order_id=10,
                    price_fixed=px_bid,
                    size=100,
                    action=b"A",
                    side=b"B",
                    sequence=1,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=1_000_200,
                    ts_recv=1_000_300,
                    order_id=11,
                    price_fixed=px_ask,
                    size=100,
                    action=b"A",
                    side=b"A",
                    sequence=2,
                )
            )
            # Trade crossing our bid
            data.extend(
                _pack_mbo(
                    ts_event=2_000_000,
                    ts_recv=2_000_100,
                    order_id=0,
                    price_fixed=px_bid - 10_000_000,  # 149.99 strictly through 150.00
                    size=50,
                    action=b"T",
                    side=b"A",
                    sequence=3,
                )
            )
            # Later book update to resolve 100ms markout
            data.extend(
                _pack_mbo(
                    ts_event=200_000_000,
                    ts_recv=200_000_100,
                    order_id=12,
                    price_fixed=px_bid + 20_000_000,
                    size=100,
                    action=b"A",
                    side=b"B",
                    sequence=4,
                )
            )
            with open(dbn_path, "wb") as f:
                f.write(data)

            # Direct DbnMboReader + MboBook check
            reader = bp.DbnMboReader(dbn_path)
            self.assertEqual(reader.metadata()["dataset"], "XNAS.ITCH")
            book = bp.MboBook()
            records = list(reader)
            self.assertEqual(len(records), 4)
            book.apply(records[0])
            book.apply(records[1])
            self.assertEqual(book.best_bid(), (px_bid, 100))
            self.assertEqual(book.best_ask(), (px_ask, 100))
            self.assertAlmostEqual(book.mid_price(), 150.005, places=6)

            # Full BacktestEngine.run_dbn with equities per-share rebate
            cfg = bp.RiskConfig(max_inventory_units=100.0, order_size_units=10.0)
            acct = bp.DynamicFeeAccount.equities(100_000.0, -0.0020, 0.0030, 0.0002)
            engine = bp.BacktestEngine(
                risk_config=cfg,
                fee_account=acct,
                latency=bp.LatencyModel.fixed(50_000),
                fill_mode="fifo",
                markout_horizons_ns=[100_000_000],
            )

            def strategy(state: bp.MarketState) -> bp.QuoteAction:
                return bp.QuoteAction.quote(
                    bid_price=state.best_bid, ask_price=state.best_ask
                )

            res = engine.run_dbn(dbn_path, strategy)
            self.assertEqual(res.events_processed, 4)
            self.assertEqual(res.fills, 1)
            self.assertAlmostEqual(res.ending_inventory_units, 10.0)
            # Net maker rebate for 10 shares: 10 * (-0.0020 + 0.0002) = -0.018 USD
            self.assertAlmostEqual(res.fees_usd, -0.018, places=6)
            self.assertIn("100ms", res.markouts_bps)

    def test_backtest_engine_jsonl_fixture_and_callback_modes(self) -> None:
        self.assertTrue(POC_FIXTURE.exists(), f"Missing fixture: {POC_FIXTURE}")

        cfg = bp.RiskConfig(
            max_inventory_units=0.5,
            max_notional_usd=50_000.0,
            max_drawdown_usd=500.0,
            max_volatility_bps=25.0,
            inventory_skew_bps_per_unit=4.0,
            order_size_units=0.1,
        )
        acct = bp.DynamicFeeAccount.kraken_pro(50_000.0, 9_950_000.0)
        lat = bp.LatencyModel.with_jitter(200_000, 25_000, seed=42)

        # 1) Callable function returning QuoteAction with 5ms callback throttling
        engine_fast = bp.BacktestEngine(
            risk_config=cfg,
            fee_account=acct,
            latency=lat,
            fill_mode="fifo",
            callback_interval_ns=5_000_000,
        )

        def fn_strategy(state: bp.MarketState) -> bp.QuoteAction:
            shift = state.mid_price * (state.reservation_shift_bps + 0.5 * state.alpha_bps) / 10_000.0
            half_spread = max(0.5 * (state.best_ask - state.best_bid), 0.1)
            return bp.QuoteAction.quote(
                bid_price=min(state.best_bid, state.mid_price + shift - half_spread),
                ask_price=max(state.best_ask, state.mid_price + shift + half_spread),
            )

        res_fast = engine_fast.run_jsonl(str(POC_FIXTURE), fn_strategy)
        self.assertGreater(res_fast.events_processed, 1_000)
        self.assertGreater(res_fast.callbacks_invoked, 0)
        self.assertLess(res_fast.callbacks_invoked, res_fast.events_processed)
        self.assertGreater(res_fast.fills, 0)
        parsed = json.loads(res_fast.to_json())
        self.assertEqual(parsed["fills"], res_fast.fills)
        self.assertEqual(len(res_fast.fill_events), res_fast.fills)

        # 2) Stateful strategy object with on_state(state) returning dict
        class DictStrategy:
            def __init__(self) -> None:
                self.seen = 0

            def on_state(self, state: bp.MarketState) -> dict:
                self.seen += 1
                return {
                    "action": "quote",
                    "bid_price": state.best_bid,
                    "ask_price": state.best_ask,
                }

        strat = DictStrategy()
        res_obj = engine_fast.run_jsonl(str(POC_FIXTURE), strat)
        self.assertEqual(strat.seen, res_obj.callbacks_invoked)
        self.assertGreater(res_obj.events_per_sec, 0.0)

    def test_latency_profile_non_colo_rtt_cancel_race(self) -> None:
        """Verify two-leg (inbound MD + outbound order) RTT cancel-race window on ts_event."""
        cfg = bp.RiskConfig(max_inventory_units=100.0, order_size_units=10.0)
        with self.assertRaises(ValueError):
            bp.BacktestEngine(
                risk_config=cfg,
                latency=bp.LatencyModel.fixed(1_000),
                latency_profile=bp.LatencyProfile.zero(),
            )

        with tempfile.TemporaryDirectory() as tmp:
            dbn_path = os.path.join(tmp, "rtt_race.dbn")
            t0 = 1_000_000_000
            px_bid = 150 * FIXED_PRICE_SCALE
            px_ask = 150 * FIXED_PRICE_SCALE + 10_000_000  # 150.01
            data = bytearray(_encode_dbn_header("XNAS.ITCH", 1, t0, t0 + 200_000_000))
            # t0: establish 150.00 x 150.01 book
            data.extend(
                _pack_mbo(
                    ts_event=t0,
                    ts_recv=t0 + 100_000,
                    order_id=1,
                    price_fixed=px_bid,
                    size=100,
                    action=b"A",
                    side=b"B",
                    sequence=1,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 1_000,
                    ts_recv=t0 + 101_000,
                    order_id=2,
                    price_fixed=px_ask,
                    size=100,
                    action=b"A",
                    side=b"A",
                    sequence=2,
                )
            )
            # t0 + 100ms: warning book update triggers cancel
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 100_000_000,
                    ts_recv=t0 + 100_100_000,
                    order_id=3,
                    price_fixed=px_ask,
                    size=50,
                    action=b"A",
                    side=b"A",
                    sequence=3,
                )
            )
            # t0 + 115ms: trade prints strictly through 150.00 (15ms after warning)
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 115_000_000,
                    ts_recv=t0 + 115_100_000,
                    order_id=0,
                    price_fixed=px_bid - 10_000_000,
                    size=25,
                    action=b"T",
                    side=b"A",
                    sequence=4,
                )
            )
            with open(dbn_path, "wb") as f:
                f.write(data)

            def cancel_on_warning(state: bp.MarketState) -> bp.QuoteAction:
                if state.exchange_ts_ns < t0 + 100_000_000:
                    return bp.QuoteAction.quote(bid_price=state.best_bid)
                return bp.QuoteAction.cancel_all()

            # Non-colo 10ms one-way (20ms RTT): cancel lands at t0 + 120ms > t0 + 115ms -> lost race!
            eng_20ms = bp.BacktestEngine(
                risk_config=cfg,
                latency_profile=bp.LatencyProfile.symmetric(10_000_000, 0, seed=1),
                fill_mode="strict_through",
            )
            res_20ms = eng_20ms.run_dbn(dbn_path, cancel_on_warning)
            self.assertEqual(res_20ms.fills, 1)
            self.assertEqual(res_20ms.lost_cancel_races, 1)
            self.assertAlmostEqual(res_20ms.cancel_win_pct, 0.0)

            # Faster 5ms one-way (10ms RTT): cancel lands at t0 + 110ms < t0 + 115ms -> cancel wins!
            eng_10ms = bp.BacktestEngine(
                risk_config=cfg,
                latency_profile=bp.LatencyProfile.symmetric(5_000_000, 0, seed=1),
                fill_mode="strict_through",
            )
            res_10ms = eng_10ms.run_dbn(dbn_path, cancel_on_warning)
            self.assertEqual(res_10ms.fills, 0)
            self.assertEqual(res_10ms.lost_cancel_races, 0)
            self.assertAlmostEqual(res_10ms.cancel_win_pct, 100.0)

    def test_tick_size_rounding_preserves_queue_ahead(self) -> None:
        """Off-grid skewed bids snap down to tick_size so FIFO queue_ahead is not bypassed."""
        cfg = bp.RiskConfig(max_inventory_units=100.0, order_size_units=10.0)
        with tempfile.TemporaryDirectory() as tmp:
            dbn_path = os.path.join(tmp, "tick_queue.dbn")
            t0 = 1_000_000_000
            px_bid = 150 * FIXED_PRICE_SCALE
            px_ask = 150 * FIXED_PRICE_SCALE + 10_000_000
            data = bytearray(_encode_dbn_header("XNAS.ITCH", 1, t0, t0 + 10_000_000))
            data.extend(
                _pack_mbo(
                    ts_event=t0,
                    ts_recv=t0 + 100,
                    order_id=1,
                    price_fixed=px_bid,
                    size=100,
                    action=b"A",
                    side=b"B",
                    sequence=1,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 1_000,
                    ts_recv=t0 + 1_100,
                    order_id=2,
                    price_fixed=px_ask,
                    size=100,
                    action=b"A",
                    side=b"A",
                    sequence=2,
                )
            )
            # 50-share trade AT 150.00 (smaller than 100-share resting queue)
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 5_000_000,
                    ts_recv=t0 + 5_000_100,
                    order_id=0,
                    price_fixed=px_bid,
                    size=50,
                    action=b"T",
                    side=b"A",
                    sequence=3,
                )
            )
            with open(dbn_path, "wb") as f:
                f.write(data)

            # Strategy emits off-grid skewed bid 150.0037
            def off_grid_bid(_state: bp.MarketState) -> bp.QuoteAction:
                return bp.QuoteAction.quote(bid_price=150.0037)

            # With tick_size=0.01: snaps down to 150.00 -> queue_ahead=100 -> 50-share trade does NOT fill
            eng_tick = bp.BacktestEngine(
                risk_config=cfg,
                latency_profile=bp.LatencyProfile.zero(),
                fill_mode="fifo",
                tick_size=0.01,
            )
            res_tick = eng_tick.run_dbn(dbn_path, off_grid_bid)
            self.assertEqual(res_tick.fills, 0)

            # Without tick_size: 150.0037 > 150.00 -> trade at 150.00 prints strictly through -> fills!
            eng_no_tick = bp.BacktestEngine(
                risk_config=cfg,
                latency_profile=bp.LatencyProfile.zero(),
                fill_mode="fifo",
                tick_size=0.0,
            )
            res_no_tick = eng_no_tick.run_dbn(dbn_path, off_grid_bid)
            self.assertEqual(res_no_tick.fills, 1)

    def test_async_external_streams_causal_order_and_zero_leakage(self) -> None:
        """External stream events merge strictly by received_ns, never leaking early exchange_ns."""
        cfg = bp.RiskConfig(max_inventory_units=100.0, order_size_units=10.0)
        with tempfile.TemporaryDirectory() as tmp:
            dbn_path = os.path.join(tmp, "async_merge.dbn")
            t0 = 1_000_000_000
            px_bid = 100 * FIXED_PRICE_SCALE
            px_ask = 100 * FIXED_PRICE_SCALE + 10_000_000
            data = bytearray(_encode_dbn_header("XNAS.ITCH", 1, t0, t0 + 20_000_000))
            data.extend(
                _pack_mbo(
                    ts_event=t0,
                    ts_recv=t0 + 1_000,
                    order_id=1,
                    price_fixed=px_bid,
                    size=50,
                    action=b"A",
                    side=b"B",
                    sequence=1,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 100_000,
                    ts_recv=t0 + 101_000,
                    order_id=2,
                    price_fixed=px_ask,
                    size=50,
                    action=b"A",
                    side=b"A",
                    sequence=2,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 5_000_000,
                    ts_recv=t0 + 5_001_000,
                    order_id=3,
                    price_fixed=px_bid,
                    size=75,
                    action=b"A",
                    side=b"B",
                    sequence=3,
                )
            )
            with open(dbn_path, "wb") as f:
                f.write(data)

            # External macro signal had early exchange_ns=t0+50_000, but arrived late at t0+6_000_000
            ext_events = [
                {
                    "exchange_ns": t0 + 50_000,
                    "received_ns": t0 + 6_000_000,
                    "stream": "macro",
                    "alpha_bps": 4.25,
                    "vol_bps": 12.5,
                }
            ]

            seen = []

            def on_state(state: bp.MarketState) -> bp.QuoteAction:
                seen.append((state.event_kind, state.alpha_bps, state.vol_bps))
                return bp.QuoteAction.hold()

            eng = bp.BacktestEngine(risk_config=cfg, latency_profile=bp.LatencyProfile.zero())
            res = eng.run_dbn(dbn_path, on_state, external_streams=ext_events)
            # First two book events must NOT see alpha_bps=4.25; only the final 'macro' event sees it!
            self.assertEqual(
                seen,
                [
                    ("book", 0.0, 0.0),
                    ("book", 0.0, 0.0),
                    ("macro", 4.25, 12.5),
                ],
            )
            self.assertEqual(res.callbacks_invoked, 3)

    def test_pnl_decomposition_and_tca_report_export(self) -> None:
        """Verify 3-way PnL decomposition, 30s markout key, and standalone HTML+JSON TCA export."""
        cfg = bp.RiskConfig(max_inventory_units=100.0, order_size_units=10.0)
        with tempfile.TemporaryDirectory() as tmp:
            dbn_path = os.path.join(tmp, "tca.dbn")
            t0 = 1_000_000_000
            px_bid = 100 * FIXED_PRICE_SCALE
            px_ask = 100 * FIXED_PRICE_SCALE + 100_000_000  # 100.10
            data = bytearray(_encode_dbn_header("XNAS.ITCH", 1, t0, t0 + 10_000_000))
            data.extend(
                _pack_mbo(
                    ts_event=t0,
                    ts_recv=t0 + 100,
                    order_id=1,
                    price_fixed=px_bid,
                    size=100,
                    action=b"A",
                    side=b"B",
                    sequence=1,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 1_000,
                    ts_recv=t0 + 1_100,
                    order_id=2,
                    price_fixed=px_ask,
                    size=100,
                    action=b"A",
                    side=b"A",
                    sequence=2,
                )
            )
            data.extend(
                _pack_mbo(
                    ts_event=t0 + 2_000_000,
                    ts_recv=t0 + 2_000_100,
                    order_id=0,
                    price_fixed=px_bid - 10_000_000,
                    size=10,
                    action=b"T",
                    side=b"A",
                    sequence=3,
                )
            )
            with open(dbn_path, "wb") as f:
                f.write(data)

            eng = bp.BacktestEngine(
                risk_config=cfg,
                latency_profile=bp.LatencyProfile.zero(),
                fill_mode="strict_through",
            )
            res = eng.run_dbn(
                dbn_path,
                lambda s: bp.QuoteAction.quote(bid_price=s.best_bid, ask_price=s.best_ask),
            )
            self.assertEqual(res.fills, 1)
            self.assertEqual(res.passive_fills, 1)
            self.assertEqual(res.cancel_race_lost_fills, 0)
            self.assertEqual(res.flatten_fills, 0)
            self.assertIn("30s", res.markouts_bps)
            self.assertEqual(len(res.block_bootstrap_ci_95_usd), 2)

            html_path = os.path.join(tmp, "tca.html")
            json_path = os.path.join(tmp, "tca.json")
            res.save_tca_report(html_path, json_path=json_path)
            self.assertIn("Bruit Transaction Cost Analysis", open(html_path).read())
            payload = json.loads(open(json_path).read())
            self.assertEqual(payload["passive_fills"], 1)
            self.assertIn("block_bootstrap_ci_95_usd", payload)


if __name__ == "__main__":
    unittest.main()
