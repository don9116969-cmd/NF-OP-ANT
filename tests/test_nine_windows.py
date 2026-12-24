"""Unified paper wiring. No external order, data or Telegram traffic."""
import json
import os
from pathlib import Path
import subprocess
from datetime import datetime, timedelta
import tempfile
import unittest
from unittest.mock import patch,Mock

from src.growth.engine import Engine
from src.growth.state import initial,load
from src.growth.telegram import report

from src.data.paper_depth import Depth


class UnifiedTests(unittest.TestCase):
    def setUp(self):
        self.now=datetime(2026,12,21,15,10,5)
        self.state=dict(initial(),mode="unified")
        self.state["f1"]=dict(base=350000,balance=348776.03,cursor="2026-12-21T10:30",
            history=[],position=dict(direction="SHORT",symbol="NIFTY29DEC26FUT",lots=1,
                                     entry_p=25627.6,sl_p=25684.46,cost=165000))
        self.enterContext(patch.dict(os.environ,{"STOP_PAPER":"0","GROWTH_CHECKPOINT":""}))
        self.store=Mock(failed=False)
        self.depth=Mock()
        self.api=Mock()
        self.engine=Engine(self.state,self.store,Mock(),self.api,self.depth)
        self.addCleanup(self.engine.worker.shutdown)
        from threading import RLock
        self.engine.pool=Mock(cash=RLock())
        self.engine.pool.free.return_value=175000.
        self.engine.shared_used={}

    def test_growth_starts_on_seal_only_before_one_second(self):
        self.engine.feed.tape=Mock()
        lookup=self.engine.feed.tape.stream.lookup
        with patch.object(self.engine.worker,"submit") as submit:
            for h,m,s in [(10,0,"NIFTY"),(14,55,"E4"),(15,10,"BN1"),(15,15,"Buffer")]:
                now=self.now.replace(hour=h,minute=m,second=0,microsecond=200000)
                lookup.return_value=None
                self.engine.process(now)
                submit.assert_not_called()
                lookup.return_value=[True]
                self.engine.process(now)
                submit.assert_called_once_with(self.engine.feed.scan,now.replace(microsecond=0)-timedelta(minutes=1),s)
                self.engine.jobs.clear()
                submit.reset_mock()

    def test_all_growth_windows_and_one_book(self):
        self.assertEqual(self.engine.signals,{339:"E4",354:"BN1",359:"Buffer"})
        self.assertEqual(self.engine.books,("growth",))
        with patch.object(self.engine.worker,"submit") as submit:
            for h,m,s in [(10,0,"NIFTY"),(14,55,"E4"),(15,10,"BN1"),(15,15,"Buffer")]:
                now=self.now.replace(hour=h,minute=m)
                self.engine.process(now)
                submit.assert_called_once_with(self.engine.feed.scan,now.replace(second=0)-timedelta(minutes=1),s)
                self.engine.jobs.clear()
                submit.reset_mock()

    def offer(self,s,now,price,lot):
        token=str(len(self.state["growth"]["positions"])+1)
        c=dict(slot=s,price=price,token=token,lot=lot,symbol=s+"CE",strike=60000,
               side="CE",liq=40000,expiry="2026-12-29")
        self.engine.offers[s]=(now.replace(second=0)-timedelta(minutes=1),c,now)
        self.depth.snapshot.return_value=Depth(token,now,((price-1,300),),((price,300),),"WS")
        with patch("src.growth.engine.ist_now",return_value=now):
            self.engine.enter(now)

    def test_buffer_warmup_respects_cooldown_without_stalling_all_afternoon(self):
        self.engine.feed.chains[False]={(60000,"PE"):("1",30)}
        self.engine.feed.tape=Mock(next_probe=900.)
        now=self.now.replace(minute=12,second=20)
        with patch("src.growth.engine.history",streak=2,next_at=101.), \
             patch("src.growth.engine.time.monotonic",return_value=100.) as clock:
            self.assertFalse(self.engine.probe_due(now))
            clock.return_value=102.
            self.assertTrue(self.engine.probe_due(now))
            self.assertFalse(self.engine.probe_due(now.replace(minute=15)))
            self.engine.offers["BN1"]=Mock()
            self.assertFalse(self.engine.probe_due(now))

    def test_late_buffer_result_never_enters(self):
        end = self.now.replace(minute=14,second=0)
        task = Mock()
        task.result.return_value = {"token":"59924"}
        self.engine.jobs["scan","Buffer",end] = task
        self.engine.process(end+timedelta(minutes=2))
        self.assertFalse(self.engine.offers)
        self.assertEqual(self.state["audit"]["2026-12-21 15:14"],"paused or timed out")
        self.depth.track_open.assert_not_called()

    def test_four_fills_route_by_index(self):
        for h,m,s,price,lot in [(10,0,"NIFTY",50,65),(14,55,"E4",100,30),
                                (15,10,"BN1",160,30),(15,15,"Buffer",150,30)]:
            self.offer(s,self.now.replace(hour=h,minute=m),price,lot)
        pos=self.state["growth"]["positions"]
        self.assertEqual(set(pos),{"NIFTY","E4","BN1","Buffer"})
        self.assertEqual(sum(p["premium"] for p in pos.values()),15550)
        self.assertEqual([c.args[0] for c in self.engine.pool.free.call_args_list],["NIFTY","E4","BN1","Buffer"])
        self.assertFalse(self.state["shadow"]["positions"])
        self.assertEqual(self.state["f1"]["balance"],348776.03)

    def test_bank_slots_share_premium_ceiling(self):
        self.offer("E4",self.now.replace(hour=14,minute=55),250,30)
        self.offer("BN1",self.now,250,30)
        self.offer("Buffer",self.now.replace(minute=15),100,30)
        self.assertEqual(set(self.state["growth"]["positions"]),{"E4","BN1"})
        self.assertFalse(self.state["shadow"]["positions"])

    def test_pool_isolation_and_shadow(self):
        offer=dict(slot="BN1",price=400,token="34",lot=30,symbol="TESTCE",strike=60000,
                   side="CE",liq=40000,expiry="2026-12-29")
        self.engine.offers["BN1"]=(self.now.replace(second=0)-timedelta(minutes=1),offer,self.now)
        self.depth.snapshot.return_value=Depth("34",self.now,((399,300),),((400,300),),"WS")
        with patch("src.growth.engine.ist_now",return_value=self.now):
            self.engine.enter(self.now)
        self.assertEqual(self.state["growth"]["positions"]["BN1"]["lots"],1)
        self.assertFalse(self.state["shadow"]["positions"])
        self.assertEqual(self.state["f1"]["balance"],348776.03)
        self.assertEqual(self.state["growth"]["balance"],75000)
