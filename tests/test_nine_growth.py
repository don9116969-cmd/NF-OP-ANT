"""No network or brokerage account. Fixtures test execution mechanics only."""
from datetime import datetime,timedelta
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock,patch
from src.growth import model as gm
from src.growth.engine import Engine,stamp,sweep
from src.growth.feed import Feed,MIN
from src.data.paper_depth import Depth,MarketDepth
from src.growth.state import initial,load
from src.nine import Store
from src.growth.telegram import report,MENU


class GrowthTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/"ledger.json"
        self.path.write_text(json.dumps(initial()))
        self.enterContext(patch.dict(os.environ,{"GROWTH_CHECKPOINT":"","STOP_PAPER":""}))
        self.store = Store(self.path)
        self.clock = datetime(2026,12,21,15,10,5)
        self.enterContext(patch("src.growth.engine.ist_now",side_effect=lambda:self.clock))
        self.end = self.clock.replace(second=0)-MIN
        self.depth = Mock()
        self.depth.minutes.summary.return_value = {"reconnects":0}
        self.depth.since.return_value = []
        self.offer = dict(slot="BN1",price=400,token="34",lot=30,symbol="TESTCE",strike=60000,
                          side="CE",liq=40000,expiry="2026-12-29")
        self.restart()

    def restart(self):
        self.e = Engine(load(self.path),self.store,Mock(),Mock(),self.depth)
        self.addCleanup(self.e.worker.shutdown)
        self.b = self.e.state["growth"]

    def enter(self):
        self.e.offers["BN1"] = (self.end,self.offer,self.clock-timedelta(seconds=1))
        self.depth.snapshot.return_value = Depth("34",self.clock,((399,30),),((400,30),),"WS")
        self.e.enter(self.clock)
        return self.b["positions"].get("BN1")

    def test_repair_interior_gap_after_restart(self):
        p=self.enter()
        t=self.end+MIN
        rows={t:(400,400,400,400,30),t+2*MIN:(400,405,390,400,30)}
        self.assertTrue(self.e.apply("34",rows,{},t+2*MIN))
        self.assertIn("gap_anchor",p)
        self.e.store.save(self.e.state,True)
        self.restart()
        p=self.b["positions"]["BN1"]
        rows[t+MIN]=(400,520,380,490,30)
        self.assertFalse(self.e.apply("34",rows,{},t+2*MIN))
        self.assertNotIn("gap_anchor",p)
        self.assertTrue(p["pending"])
        self.assertIn("BN1",self.b["positions"])

    def test_depth_sweep(self):
        self.assertEqual(sweep([(10,3),(12,5)],6),66)
        self.assertIsNone(sweep([(10,3)],4))

    def test_reject_stale_future_or_crossed(self):
        for delta,bid in ((-3,399),(1,399),(0,400),(0,401)):
            with self.assertRaises(ValueError):
                Depth("34",self.clock+timedelta(seconds=delta),((bid,30),),((400,30),),"WS").validate(self.clock)

    def test_shared_cap_and_separate_books(self):
        p = self.enter()
        self.assertEqual(p["lots"],1)
        self.assertEqual(gm.size(self.b,"Buffer","2026-12-21",200,30,5000),0)
        self.assertIsNot(self.e.state["shadow"]["positions"]["BN1"],p)
        self.restart()
        self.assertEqual(self.b["positions"]["BN1"],p)
        self.assertEqual(len(self.b["positions"]),1)

    def test_depth_must_arrive_after_submission(self):
        self.e.offers["BN1"] = (self.end,self.offer,self.clock)
        for ts,token in ((self.clock-timedelta(seconds=1),"34"),(self.clock,"35")):
            self.depth.snapshot.return_value = Depth(token,ts,((399,30),),((400,30),),"WS")
            self.e.enter(self.clock)
            self.assertFalse(self.b["positions"])

    def test_pending_survives_restart_and_gap(self):
        p = self.enter()
        self.clock += timedelta(seconds=1)
        self.depth.since.return_value = [(self.clock,290)]
        self.e.monitor("growth","BN1",p,self.clock)
        self.restart()
        p = self.b["positions"]["BN1"]
        self.assertEqual(p["pending"],"stop")
        self.clock += timedelta(seconds=1)
        for units in (29,30):
            self.depth.snapshot.return_value = Depth("34",self.clock,((280,units),),((282,30),),"WS")
            self.e.monitor("growth","BN1",p,self.clock)
            self.assertEqual(len(self.b["history"]),int(units==30))
        self.restart()
        self.assertEqual(self.b["history"][0]["xp"],280)
        self.assertLess(self.b["balance"],71400)
        self.assertFalse(self.b["positions"])

    def test_pause(self):
        self.e.paused = True
        self.assertIsNone(self.enter())

    def test_expired_order(self):
        self.clock += MIN
        self.assertIsNone(self.enter())

    def test_checkpoint_failure(self):
        self.store.failed = True
        self.assertIsNone(self.enter())

    def test_bad_balance_prevents_restart(self):
        self.b["balance"] -= 1
        self.store.save(self.e.state)
        with self.assertRaises(ValueError):
            self.restart()

    def test_history_only_once_and_excludes_pre_fill_spike(self):
        p = self.enter()
        ts = self.end+MIN
        self.e.apply("34",{ts:(400,900,100,400,30)}, {})
        self.assertFalse(p["pending"])
        for _ in range(2):
            self.e.apply("34",{ts+MIN:(400,520,380,490,30)}, {})
        self.assertEqual(p["bars"],2)
        self.assertAlmostEqual(p["stop"],472)

    def test_growth_steps_friday_and_liquidity(self):
        for balance,want in [(169999,1),(170000,2),(235000,3),(600000,5)]:
            self.b["balance"] = balance
            self.assertEqual(gm.size(self.b,"BN1","2026-12-21",100,30,9999),want)
        self.assertEqual(gm.size(self.b,"BN1","2026-12-18",100,30,9999),2)
        self.assertEqual(gm.size(self.b,"BN1","2026-12-21",100,30,5),1)

    def test_nifty_breaker_reset(self):
        for d,x in [(21,180),(22,65)]:
            ts = f"2026-12-{d} 10:00"
            gm.enter(self.b,"NIFTY",ts,"CE",25000,"2026-12-29",65,90,5000)
            gm.settle(self.b,"NIFTY",ts,x,"test")
        self.assertFalse(gm.allowed(self.b,"NIFTY","2026-12-23"))
        self.assertTrue(gm.allowed(self.b,"NIFTY","2027-01-01"))

    def test_coverage_gaps_reported(self):
        self.e.summaries(self.clock.date())
        self.assertIn("0/13",self.e.send.call_args_list[0].args[0])

    def test_signal_time_and_normalization(self):
        t = self.clock.replace(hour=11,minute=29,second=0)
        feed = Feed(Mock(),self.depth)
        feed.nifty = lambda end:{end:("CE",25000)}
        feed.chains[True] = {(25000,"CE"):("34",65,"TESTCE","2026-12-29")}
        feed.candles = lambda token,start,end:{t-i*MIN:(90.,91.,89.,90.,100.) for i in range(5)}
        with patch("src.growth.feed.ist_now",return_value=t+MIN):
            self.assertEqual(feed.scan(t,"NIFTY")["liq"],6500)

    def test_qualified_cut(self):
        p = gm.enter(self.b,"NIFTY","2026-12-21 10:00","PE",25000,"2026-12-29",65,90,5000)
        p["bars"] = 59
        gm.advance(p,stamp(self.clock),78,70,71)
        self.assertEqual(p["pending"],"Cond60")

    def test_fallback_failure_preserves_pending(self):
        p = self.enter()
        self.e.order_exit("growth",p,"stop",300,self.clock)
        self.clock += timedelta(seconds=2)
        self.depth.snapshot.side_effect = RuntimeError("throttled")
        self.e.feed.scan = Mock(return_value=None)
        self.e.step(self.clock)
        self.assertEqual(load(self.path)["growth"]["positions"]["BN1"]["pending"],"stop")

    def test_held_trade_cannot_consume_same_depth_twice(self):
        p = self.enter()
        self.e.order_exit("growth",p,"stop",300,self.clock)
        self.clock += timedelta(seconds=2)
        self.e.consumed["growth","34"] = self.clock
        self.depth.snapshot.return_value = Depth("34",self.clock,((300,30),),((302,30),),"WS")
        self.e.monitor("growth","BN1",p,self.clock)
        self.assertFalse(self.b["history"])
