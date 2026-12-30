import unittest
from datetime import datetime
from math import fsum

from src.performance import REFERENCE, comparison
from src.portfolios import SLOTS


class PerformanceTest(unittest.TestCase):
    def setUp(self):
        self.state = dict(growth=dict(history=[]), f1=dict(history=[]))
        self.rows = []

    def report(self, at):
        now = datetime.fromisoformat(at)
        return comparison(self.state, self.rows, now.date(), now)

    def test_reference_matches_archived_aggregate(self):
        self.assertEqual(set(REFERENCE), {s for group in SLOTS.values() for s in group})
        net, trades, wins = zip(*REFERENCE.values())
        self.assertAlmostEqual(fsum(net), 300473.118642)
        self.assertEqual((sum(trades), sum(wins)), (188, 97))

    def test_complete_sessions_only(self):
        self.assertIn("No completed", self.report("2026-12-28 15:29"))
        self.state["f1"]["history"] = [dict(exit="2026-12-29", net=-50)]
        partial = self.report("2026-12-29 15:29")
        self.assertIn("Sessions 1", partial)
        self.assertIn("All nine · ₹+0.00 / ₹+1,963.88", partial)
        self.assertIn("Win rate —", partial)
        self.assertIn("All nine · ₹-50.00", self.report("2026-12-29 15:30"))
        self.assertIn("Sessions 5", self.report("2027-01-03 12:00"))

    def test_mixed_journals_no_duplicates_or_replays(self):
        self.rows = [dict(strategy="Portfolio P3: Swing", record_type=kind, date=d, net_pnl=n)
                     for kind, d, n in [("forward_paper", "2026-12-24", 999),
                                        ("replay", "2026-12-28", 999),
                                        ("forward_paper", "2026-12-28", "100.50")]]
        self.state["growth"]["history"] = [
            dict(strategy=slot, entry="2026-12-24 15:00", exit="2026-12-29 09:15",
                 ep=80, xp=82, side="PE", strike=25000, lots=1, lot=65,
                 premium=5200, net=net, fees=50, reason="exit")
            for slot, net in [("NIFTY", 80), ("BN1", -30)]]
        self.state["f1"]["history"] = [dict(exit="2026-12-30", net=-200)]
        result = self.report("2026-12-30 15:31")
        for expected in ("All nine · ₹-49.50 / ₹+5,891.63", "Win rate 50% / 52% · Count 4 / 188",
                         "NIFTY Options · ₹+180.50", "BANKNIFTY Options · ₹-30.00",
                         "Futures F1 · ₹-200.00", "Cond60 · ₹+80.00", "P3 · ₹+100.50"):
            self.assertIn(expected, result)
        self.assertLess(len(result), 4096)
