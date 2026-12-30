import math
import unittest

from research.layer2_fee_sim import (
    DynamicFeeAccount,
    THIRTY_DAYS_NS,
    annualized_return_pct,
    annualized_sharpe,
    lookup_tier,
)


class Layer2FeeSimTests(unittest.TestCase):
    def test_lookup_tier_uses_max_of_volume_and_aop(self):
        self.assertEqual(lookup_tier(0.0, 0.0).name, "Tier 1")
        self.assertEqual(lookup_tier(0.0, 50_000.0).name, "Tier 5")
        self.assertEqual(lookup_tier(0.0, 50_000.0).maker_bps, 15.0)
        self.assertEqual(lookup_tier(0.0, 50_000.0).taker_bps, 30.0)
        self.assertEqual(lookup_tier(10_000_000.0, 10_000.0).name, "Tier 12")
        self.assertEqual(lookup_tier(10_000_000.0, 10_000.0).maker_bps, 0.0)
        self.assertEqual(lookup_tier(500_000_000.0, 50_000.0).taker_bps, 5.0)

    def test_dynamic_account_climbs_tiers_and_expires_30d_window(self):
        acct = DynamicFeeAccount(initial_balance_usd=50_000.0, starting_30d_volume_usd=0.0)
        self.assertEqual(acct.current_tier().name, "Tier 5")

        # Record $10M of maker volume across 2 fills -> climbs to Tier 12 (0 bps maker)
        fee1 = acct.record_fill(ts_ns=1_000, notional_usd=5_000_000.0, is_maker=True, gross_pnl_usd=0.0)
        self.assertAlmostEqual(fee1, 5_000_000.0 * 15.0 / 10_000.0)
        self.assertEqual(acct.current_tier(1_000).name, "Tier 11")
        self.assertEqual(acct.current_tier(1_000).maker_bps, 2.0)

        fee2 = acct.record_fill(ts_ns=2_000, notional_usd=5_000_000.0, is_maker=True, gross_pnl_usd=0.0)
        self.assertAlmostEqual(fee2, 5_000_000.0 * 2.0 / 10_000.0)
        self.assertEqual(acct.current_tier(2_000).name, "Tier 12")
        self.assertEqual(acct.current_tier(2_000).maker_bps, 0.0)

        # After 30 days + 1ns, old volume expires and tier reverts based on equity
        later = 2_000 + THIRTY_DAYS_NS + 1
        self.assertEqual(acct.current_tier(later).name, "Tier 4")  # equity dropped below 50k due to fees

    def test_starting_volume_preserves_active_session_tier(self):
        acct = DynamicFeeAccount(initial_balance_usd=50_000.0, starting_30d_volume_usd=10_000_000.0)
        fee = acct.record_fill(ts_ns=1_000, notional_usd=100_000.0, is_maker=True, gross_pnl_usd=25.0)
        self.assertEqual(fee, 0.0)
        self.assertAlmostEqual(acct.equity_usd, 50_025.0)

    def test_annualized_return_and_sharpe_summary(self):
        self.assertAlmostEqual(annualized_return_pct(1.0, 36.5, compounded=False), 10.0)
        self.assertAlmostEqual(annualized_return_pct(1.0, 36.5, compounded=True), 10.46221254, places=5)
        self.assertAlmostEqual(annualized_sharpe([0.01, 0.03], periods_per_year=365.0), math.sqrt(2.0) * math.sqrt(365.0))

        acct = DynamicFeeAccount(initial_balance_usd=100_000.0, starting_30d_volume_usd=10_000_000.0)
        day_ns = 86_400 * 1_000_000_000
        acct.record_fill(ts_ns=1_000, notional_usd=50_000.0, is_maker=True, gross_pnl_usd=500.0)
        acct.record_fill(ts_ns=1_000 + int(13.5 * day_ns), notional_usd=50_000.0, is_maker=True, gross_pnl_usd=600.0)
        s = acct.summary(period_returns=[0.005, 0.006], periods_per_year=4.0 * 365.0)
        self.assertEqual(s["net_return_pct"], 1.1)
        self.assertEqual(s["duration_days"], 13.5)
        self.assertAlmostEqual(s["annualized_return_simple_pct"], 29.74, places=2)
        self.assertGreater(s["annualized_return_compounded_pct"], 34.0)
        self.assertGreater(s["annualized_sharpe"], 0.0)


if __name__ == "__main__":
    unittest.main()
