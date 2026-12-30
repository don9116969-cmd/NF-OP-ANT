import os
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

from live_paper_trader import LivePaperTrader
from src import paper_handoff
from src.data.paper_depth import MarketDepth
from src.growth.tape import Tape


class OvernightSafety(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, TRADING_MODE="PAPER",ALLOW_REAL_ORDERS="0",NFOP_NINE="1"))
        self.depth=MarketDepth(Mock(),live=True)
        self.depth.connected.set()
        self.open=datetime(2026,12,31,9,15)

    def test_reserve_open_before_volume_calibration_and_after_disconnect(self):
        depth=self.depth
        depth.upstox=SimpleNamespace(reserve=SimpleNamespace(active=True),
                                      opens={"42":(self.open,777.)},recover_f1_open=Mock())
        tape=Tape(SimpleNamespace(depth=depth,minutes=depth.growth_minutes),Mock())
        params=dict(symboltoken="42",exchange="NFO",fromdate="2026-12-31 09:15",todate="2026-12-31 09:15")
        with patch("src.growth.tape.ist_now",return_value=self.open):
            with self.assertRaises(ConnectionError):
                tape.f1(params)
            depth.reserve_opens["42"]=(self.open,100.)
            self.assertEqual(tape.f1(params)["data"][0][1:],[100.,None,None,None,None])
            depth.disconnect(0)
            depth.connected.set()
            self.assertFalse(depth.reserve_opens)
            with self.assertRaises(ConnectionError):
                tape.f1(params)
            depth.upstox.recover_f1_open.assert_not_called()

    def test_both_stop_crossings_saved_before_first_attempt(self):
        trader=LivePaperTrader.__new__(LivePaperTrader)
        trader.broker=SimpleNamespace(depth=self.depth)
        trader.buffered_from={}
        trader.active_positions={slot:dict(entry_order=dict(order_id=slot),contract=dict(token="42"),
            entry_time="2026-12-30 15:00",sl_p=60,tp_p=120,deadline="2026-12-31T15:15:00")
            for slot in ("p2","p3")}
        since=self.open.replace(hour=13,minute=2)
        self.depth.track_open("42")
        self.depth.transfer["42"].extend([(since,80),(since+timedelta(seconds=1),59),
                                          (since+timedelta(seconds=2),82)])
        saved=[]
        trader.save_active_positions=lambda:saved.append({k for k,v in trader.active_positions.items()
                                                         if v.get("pending_exit")})
        trader._check_depth_exit=Mock(side_effect=TimeoutError)
        receipt=dict(previous="morning",since=since.isoformat(),last_scan={},orders=["p2","p3"])
        with patch.object(paper_handoff,"ist_now",return_value=since+timedelta(seconds=2)):
            with self.assertRaises(TimeoutError):
                paper_handoff._resume(trader,receipt)
        self.assertEqual(saved,[{"p2","p3"}])

    def test_timed_p2_and_brief_p3_stop_survive_same_strike_rebound(self):
        trader=LivePaperTrader.__new__(LivePaperTrader)
        trader.broker=SimpleNamespace(depth=self.depth)
        first=self.open
        trader.buffered_from={k:first-timedelta(microseconds=1) for k in ("p2","p3")}
        trader.active_positions={slot:dict(entry_order=dict(order_id=slot),contract=dict(token="42"),
            entry_time="2026-12-30 15:00",sl_p=60,tp_p=120,
            deadline="2026-12-31T09:15:00" if slot=="p2" else "2027-01-04T15:15:00")
            for slot in ("p2","p3")}
        self.depth.track_open("42")
        self.depth.transfer["42"].extend([(first,80),(first+timedelta(milliseconds=500),59),
                                          (first+timedelta(seconds=1),82)])
        self.assertTrue(trader.latch_transfer_exits())
        self.assertEqual(trader.active_positions["p2"]["pending_exit"]["reason"],"Time/Expiry Exit")
        self.assertEqual(trader.active_positions["p3"]["pending_exit"]["reason"],"SL Hit")
        self.assertFalse(trader.latch_transfer_exits())
