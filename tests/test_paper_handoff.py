"""Offline runner handover, including a real local Git remote and two separate clones."""
import json
import os
import tempfile
import unittest
from contextlib import chdir
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd

import live_paper_trader as live
from src import paper_handoff as h
from src.data.paper_depth import Depth, MarketDepth
from src.paper_execution import PaperBroker, apply_entry
from src.utils import journal_manager as journal
from config import config


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026,12,16,13,2,5)
        self.enterContext(patch.dict(os.environ,GIT_CONFIG_COUNT="0",GITHUB_RUN_ID="101",GITHUB_RUN_ATTEMPT="1",
                                    GITHUB_REPOSITORY="offline/test",GITHUB_TOKEN="unused",STOP_PAPER="0"))
        self.enterContext(patch.object(h,"ist_now",side_effect=lambda:self.now))
        self.enterContext(patch.object(live,"get_ist_now",side_effect=lambda:self.now))
        self.enterContext(patch.object(h.requests,"request",side_effect=AssertionError("No network")))
        self.a = h.Shift("morning")
        os.environ["GITHUB_RUN_ID"]="102"
        self.b = h.Shift("afternoon")
        self.api=Mock()
        self.feed=MarketDepth(self.api)
        self.feed.connected.set()
        self.trader=live.LivePaperTrader("portfolio")
        self.trader.broker=PaperBroker(self.feed,lambda:self.now,self.advance)
        self.root=Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.enterContext(chdir(self.root))
        self.enterContext(patch.multiple(journal, DATA_DIR="data", TRADE_JOURNAL_CSV="data/trade_journal.csv",
                                        TRADE_JOURNAL_MD="data/trade_journal.md",
                                        ACTIVE_POSITIONS_JSON="data/active_positions.json",
                                        FUTURES_JOURNAL_CSV="data/futures_journal.csv",
                                        FUTURES_STATE_JSON="data/futures_state.json",
                                        LEDGER_CSV="data/ledger.csv"))
        for name in ("send_trade_exit_alert","refresh_markdown_journal","git_sync_push"):
            self.enterContext(patch.object(live,name,return_value=True))

    def advance(self,seconds):
        self.now += timedelta(seconds=seconds)

    def book(self,token="42",price=80.):
        return Depth(token,self.now,((price,65),),((price+.1,65),),"WS")

    def test_readiness_checks_every_contract_and_age(self):
        self.feed.latest["42"]=self.book()
        self.assertFalse(h.fresh(self.feed,{"42","43"},self.now))
        self.feed.latest["43"]=self.book("43")
        self.assertTrue(h.fresh(self.feed,{"42","43"},self.now))
        self.advance(3)
        self.assertFalse(h.fresh(self.feed,{"42","43"},self.now))
        self.feed.connected.clear()
        self.assertFalse(h.fresh(self.feed,set(),self.now))

    def test_stale_wrong_owner_or_changed_tokens_never_release(self):
        status=dict(state="success",context="paper/ready/101-1",description=f"102-1 {self.now.isoformat()} {h.fingerprint({'42'})}")
        self.assertEqual(h.matched(status,"101-1",{"42"},self.now),"102-1")
        self.assertIsNone(h.matched(status,"101-2",{"42"},self.now))
        self.assertIsNone(h.matched(status,"101-1",{"43"},self.now))
        self.advance(21)
        self.assertIsNone(h.matched(status,"101-1",{"42"},self.now))

    def test_timeout_and_decision_protection(self):
        self.trader.health_monitor=Mock()
        with patch.object(h,"refresh",return_value={"owner":"101-1"}), patch.object(h,"git",return_value="abc"), \
                patch.object(self.a,"api",side_effect=h.requests.Timeout) as api:
            self.assertFalse(self.a.release(self.trader,self.now.replace(minute=15)))
            api.assert_not_called()
            self.assertFalse(self.a.release(self.trader,self.now))
            self.assertFalse(self.a.transferred)
            self.trader.health_monitor.warn.assert_called_once()

    def test_cannot_run_live(self):
        with patch.dict(os.environ,ALLOW_REAL_ORDERS="1"):
            with self.assertRaises(RuntimeError):
                h.Shift("morning")
            with self.assertRaises(RuntimeError):
                h.resume(self.trader,{})

    def test_owner_conflict_or_changed_order_stops_trading(self):
        with self.assertRaises(RuntimeError):
            h.resume(self.trader,dict(previous="101-1",since=self.now.isoformat(),last_scan={},orders=["missing"]))
        with patch.object(h,"refresh",return_value={"slot":"afternoon","day":str(self.now.date()),"owner":"102-1"}):
            self.assertEqual(self.a.admit(),"skip")
        with patch.object(h,"publish",side_effect=h.subprocess.TimeoutExpired("push",15)):
            with self.assertRaises(h.subprocess.TimeoutExpired):
                self.a.transfer(self.trader,"102-1",self.now)
            self.assertTrue(self.a.transferred)

    def setup_remote(self):
        h.git("init","--bare","--initial-branch=main","origin.git")
        for folder in ("morning","afternoon"):
            h.git("clone",str(self.root/"origin.git"),folder)
            with chdir(folder):
                h.git("config","user.email","test@example.invalid")
                h.git("config","user.name","Offline Test")
                if folder=="morning":
                    Path("data").mkdir()
                    Path("data/active_positions.json").write_text("{}")
                    Path("data/trade_journal.md").write_text("prior session")
                    h.git("add","data")
                    h.git("commit","-m","seed")
                    h.git("push","origin","main")
                    self.assertEqual(self.a.admit(),"primary")

    def test_two_runners_short_stop_and_rebound_single_fresh_exit(self):
        self.setup_remote()
        day=self.now.date()
        entry=self.now.replace(hour=12,minute=45)
        p=dict(slot_key="p1",entry_time=str(entry),signal_time="12:44:00",strike=25900,
               symbol="TEST",opt_type="CE",expiry_date="2026-12-22",max_hold_mins=180,
               strategy_name=config.P1_STRATEGY_NAME,contract=dict(token="42",lotsize=65,symbol="TEST"))
        order=dict(side="BUY",price=100.,filled_at=entry.isoformat(),filled_qty=65,source="WS",token="42",
                   order_id="entry",reference=100.,latency_ms=250,bid=99.9,ask=100.,adverse_bps=0,
                   submitted=entry.isoformat(),signal_to_fill_ms=350)
        apply_entry(p,order)
        self.trader.active_positions["p1"]=p
        self.trader.last_poll=entry
        self.trader.last_scan={"p1":entry}
        with chdir("morning"):
            self.trader.save_active_positions()
            h.git("add","data")
            h.git("commit","-m","open position")
            h.git("push","origin","main")
        standby=live.LivePaperTrader("portfolio")
        standby.broker=self.trader.broker
        standby.connect_angel_one=Mock(return_value=True)
        standby._warm_depth=Mock()
        self.feed.latest["42"]=self.book()
        statuses=[]
        def api(path,body=None):
            if path.startswith("actions/"):
                return {"status":"in_progress","path":".github/workflows/trading_bot.yml","head_branch":"main"}
            if path.startswith("statuses/"):
                statuses.append(body)
                return {}
            return statuses
        self.a.api=self.b.api=api
        self.trader._paper_wait=Mock()
        def exchange(_):
            with chdir(self.root/"morning"):
                Path("data/trade_journal.md").write_text("morning summary")
                self.assertTrue(self.a.release(self.trader,self.now))
            self.feed.transfer["42"].extend([(self.now-timedelta(seconds=.1),81),
                                            (self.now+timedelta(seconds=.1),75),
                                            (self.now+timedelta(seconds=.4),83)])
            self.advance(1)
        # Linux subprocess.wait also sleeps while Git exits. Only simulate the
        # standby loop's wait, never the process-wide time.sleep function.
        with chdir("afternoon"), patch.object(h,"clock",wraps=h.clock) as standby_clock:
            standby_clock.sleep.side_effect = exchange
            self.assertEqual(self.b.admit(),"standby")
            state=self.b.standby(standby)
        with chdir("afternoon"):
            self.assertEqual(state["owner"],"102-1")
            self.assertEqual(Path("data/trade_journal.md").read_text(),"morning summary")
            self.assertFalse(Path("data/paper_orders.jsonl").exists())
            standby.init_today_state(day)
            self.assertEqual(standby.daily_trade_count["p1"],1)
            self.feed.snapshot=Mock(side_effect=lambda token,after:self.book(price=82.))
            msg=h.resume(standby,state)
            self.assertIn("no detected quote gaps",msg)
            self.assertEqual(standby.last_scan["p1"],entry)
            self.assertIsNone(standby.active_positions["p1"])
            rows=pd.read_csv("data/trade_journal.csv")
            self.assertEqual(len(rows),1)
            self.assertEqual(rows.exit_p.item(),82.)
            events=[json.loads(x) for x in Path("data/paper_orders.jsonl").read_text().splitlines()]
            self.assertEqual([e["status"] for e in events],["SUBMITTED","FILLED"])
            self.assertEqual(events[-1]["reference"],75)
            self.assertEqual(events[-1]["trigger_reason"],"SL Hit")
            live.send_trade_exit_alert.assert_called_once()
            self.api.placeOrder.assert_not_called()
