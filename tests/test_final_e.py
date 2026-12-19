import csv
from datetime import datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from src.final_e import FinalE, initial
from src import cloud_health, paper_books
from src.utils.git_sync import LIVE_STATE_FILES
from src.data.paper_depth import Depth
from src.paper_execution import apply_entry
from live_paper_trader import LivePaperTrader
from config import config


class FinalTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / "final_e.json"
        self.path.write_text(json.dumps(initial()))
        self.risk = FinalE(self.path)
        self.now = datetime(2026, 12, 1, 10)

    def test_single_routing(self):
        t = LivePaperTrader("portfolio")
        t.enable_final_e()
        self.assertEqual(t.books(), (t,))
        self.assertEqual(t.book, "E")
        self.assertEqual(t.capital, 100000)
        self.assertEqual(cloud_health.accounts(), "E")
        self.assertIn("data/final_e.json", LIVE_STATE_FILES)
        self.assertEqual(t.position_path, "data/active_positions.json")
        self.assertEqual(config.PAPER_MAX_ENTRY_SECONDS, 60)
        with patch.dict("os.environ", ALLOW_REAL_ORDERS="1"):
            with self.assertRaises(RuntimeError):
                t.enable_final_e()

    def test_monthly_loss_next_minute_restart_and_dedup(self):
        r, n = self.risk, self.now
        r.observe(n, 0, 9000, [])
        losses = [("a", n, -100)]
        r.observe(n, -100, 0, losses)
        self.assertFalse(r.reason())
        losses.append(("b", n+timedelta(minutes=1), -200))
        r.observe(n+timedelta(minutes=1), -300, 0, losses)
        r = FinalE(self.path)
        r.observe(n+timedelta(minutes=2), -300, 0, losses)
        self.assertEqual(r.state["daily"], -300)
        self.assertEqual(r.state["restart"], "2026-12-17")
        self.assertIn("Monthly", r.reason())
        r.observe(datetime(2026,12,16), -300, 0, [])
        self.assertIn("Monthly", r.reason())
        r.observe(datetime(2026,12,17), -300, 0, [])
        self.assertFalse(r.reason())
        r.observe(datetime(2026,12,18), -400, 0, [("c",datetime(2026,12,18),-100)])
        self.assertFalse(r.reason())

    def test_calendar_rollover_and_overnight(self):
        r = self.risk
        r.observe(datetime(2026,12,29), 0, 9000, [])
        n = datetime(2026,12,30)
        r.observe(n,-50,500,[("exit",n,-50)])
        self.assertIn("Monthly",r.reason())
        r.observe(datetime(2027,1,1),-50,600,[])
        self.assertEqual(r.state["month_base"],450)
        self.assertFalse(r.state["trigger"])

    def test_weekly_mark_freeze_and_recovery(self):
        r, n = self.risk, self.now
        r.observe(n, 0,-900,[])
        r.observe(n, 0,0,[])
        self.assertIn("recovery",r.reason())
        r.observe(n,0,-50,[])
        self.assertFalse(r.reason())
        r.observe(n,0,-6500,[])
        r = FinalE(self.path)
        r.observe(n+timedelta(days=1),0,50,[])
        self.assertIn("loss",r.reason())
        r.observe(n+timedelta(days=6),0,50,[])
        self.assertFalse(r.reason())
        self.assertEqual(r.state["week_base"],50)

    def test_journal_and_unavailable_depth_fail_closed(self):
        n = self.now
        journal = self.root / "trade_journal.csv"
        journal.write_text("strategy,record_type,date,exit_time,exit_order_id,net_pnl\n"
                           "Portfolio P2,forward_paper,2026-12-01,09:15:00,x,3500\n")
        t = Mock(journal_path=journal,active_positions={})
        self.assertIn("Daily",self.risk.refresh(t,n))
        self.assertFalse(self.risk.refresh(t,n+timedelta(days=1)))
        t.active_positions["p3"] = dict(contract=dict(token="5"),lot_size=65,cost=5200)
        t.broker.depth.condition = __import__("threading").Condition()
        t.broker.depth.latest = {}
        self.assertIn("unavailable",self.risk.refresh(t,n+timedelta(days=1)))
        t.broker.depth.latest["5"] = Depth("5",n+timedelta(days=1),((80,65),),((81,65),),"WS")
        self.assertFalse(self.risk.refresh(t,n+timedelta(days=1)))
        self.assertLess(self.risk.state["last"],3500)

    def test_missing_state_rejected(self):
        self.path.write_text("{}")
        with self.assertRaises(ValueError):
            FinalE(self.path)
