"""Offline fixtures for routing and timing only. No exchange or alert connections."""
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import pandas as pd

import live_paper_trader as live
from config import config
from src import paper_handoff as handoff, cloud_health as health
from src.data.paper_depth import Depth, MarketDepth
from src.data.session_feed import CandleFeed
from src.data.real_option_feed import select_real_portfolio_strike
from src.notifications import notifier
from src.paper_execution import PaperBroker, apply_entry, close_record
from src.paper_books import card
from src.utils import journal_manager as journal


class ParallelPaper(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(TemporaryDirectory())
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(temp)
        Path("data").mkdir()
        self.enterContext(patch.object(journal,"DATA_DIR","data"))
        self.enterContext(patch.object(live,"git_sync_push"))
        self.a = live.LivePaperTrader("portfolio")
        # Retired accounts are fixtures for legacy artifact and recovery tests only.
        self.a.shadow = live.LivePaperTrader("portfolio", book="B")
        self.a.parallel = self.a.shadow.parallel = True
        self.b = self.a.shadow
        self.now = datetime(2026,12,16,15)
        self.day = self.now.date()
        self.depth = MarketDepth(Mock())
        self.price = 80.
        self.depth.snapshot = lambda token,arrival: Depth(token,arrival,((self.price-.05,65),),
                                                         ((self.price,65),),"WS")

    def broker(self):
        def advance(delay):
            self.now += timedelta(seconds=delay)
        return PaperBroker(self.depth,now=lambda:self.now,sleep=advance)

    def position(self, book):
        return dict(book=book,slot_key="p2",strategy_name=config.P2_STRATEGY_NAME,
                    contract=dict(token="42",lotsize=65,symbol="TEST"),symbol="TEST",
                    entry_time=str(self.now),signal_time="14:59:00",expiry_date="2026-12-29",
                    strike=25000,opt_type="CE",max_hold_days=1)

    def test_unified_lot_boundaries_and_rejections(self):
        from src.paper_execution import final_e_lots
        self.enterContext(patch.dict(os.environ,NFOP_NINE="1"))
        self.assertEqual([final_e_lots(x) for x in (100000,149999.99,150000,225000,750000,900000)],
                         [1,1,2,3,10,10])
        with self.assertRaises(ValueError):final_e_lots(float("nan"))
        broker=self.broker()
        pos=dict(self.position("E"),lots=2,sizing_equity=150000)
        self.assertIsNone(broker.execute(pos,"BUY",80,free_cash=150000))
        self.assertIn("quantity",broker.last_rejection)
        self.depth.snapshot=lambda token,arrival:Depth(token,arrival,((79,130),),((self.price,130),),"WS")
        self.assertIsNone(broker.execute(pos,"BUY",80,free_cash=10400))
        self.assertIn("cash",broker.last_rejection)
        self.price=93
        self.assertIsNone(broker.execute(pos,"BUY",80,free_cash=150000))
        self.assertIn("budget",broker.last_rejection)
        pos.update(lots=11,sizing_equity=900000)
        self.assertIsNone(broker.execute(pos,"BUY",80,free_cash=900000))

    def test_replay_scans_p2_even_with_p3_signal(self):
        Path("data/nifty_1min_real.csv").write_text("timestamp,close\n2026-12-16 14:59:00,25000\n")
        for slot in ("p1","p2","p3","p4"):
            self.enterContext(patch.object(live,"evaluate_"+slot+"_entry",return_value={"symbol":"TEST"}))
        live.LivePaperTrader("portfolio").run_replay_demonstration()
        self.assertFalse(live.evaluate_p2_entry.call_args.kwargs["p3_entered_today"])

    def test_final_e_b_same_contract_scan_restart_and_risk(self):
        from threading import RLock
        from src.final_e import initial
        from src.growth.state import initial as growth_initial
        from src.nine import summary
        self.enterContext(patch.dict(os.environ,NFOP_NINE="1"))
        self.enterContext(patch.object(live,"get_ist_now",side_effect=lambda:self.now))
        Path("data/final_e.json").write_text(json.dumps(initial()))
        Path("data/active_positions.json").write_text("{}")
        Path("data/trade_journal.csv").write_text(
            "date,strategy,record_type,net_pnl,exit_time,exit_order_id,entry_time\n"
            "2026-12-15,Portfolio P1,forward_paper,50000,12:00:00,old,11:00:00\n")
        def restore():
            t=live.LivePaperTrader("portfolio")
            t.enable_final_e()
            t.broker=self.broker()
            t.init_today_state(self.day)
            t.nine=Mock(cash=RLock())
            t.nine.free.side_effect=lambda:150000-t._deployed_option_capital()
            t.notifications=[]
            return t
        t=restore()
        t.feed=Mock(requests=0,hits=0,throttles=0,spot_status="ok")
        self.depth.connected.set()
        self.depth.snapshot=lambda token,arrival:Depth(token,arrival,((79,130),),((80,130),),"WS")
        frame=pd.DataFrame({"timestamp":pd.date_range("2026-12-16 09:15","2026-12-16 14:59",freq="min")})
        frame.attrs["confirmed"]=set(frame.timestamp)
        self.assertFalse(t.risk.refresh(t,self.now))
        audit=self.enterContext(patch.object(live,"audit_scan"))
        for slot in ("p3","p2"):
            self.depth.latest["42"]=self.depth.snapshot("42",self.now)
            pos=dict(self.position("E"),slot_key=slot,entry_p=80,max_hold_days=3 if slot=="p3" else 1,
                     strategy_name=getattr(config,slot.upper()+"_STRATEGY_NAME"))
            with patch.object(live,"evaluate_"+slot+"_entry",return_value=pos) as evaluate:
                t._scan_pillar(slot,frame,self.day,self.now,25000)
                self.assertEqual(audit.call_args.args[0]["reason"],"Filled")
                if slot=="p2":
                    self.assertFalse(evaluate.call_args.kwargs["p3_entered_today"])
        self.assertEqual(len(t.notifications),2)
        other=restore()
        a,b=[other.active_positions[k] for k in ("p2","p3")]
        self.assertEqual((a["lots"],b["lots"]),(2,2))
        self.assertNotEqual(a["entry_order"]["order_id"],b["entry_order"]["order_id"])
        self.assertLess(a["deadline"],b["deadline"])
        self.assertAlmostEqual(other._deployed_option_capital(),a["reserve"]+b["reserve"])
        self.assertIn("insufficient displayed quantity",other.risk.refresh(other,self.now))
        def report():
            return summary(dict(growth_initial(),f1=dict(history=[],position=None)),self.day,"/nifty",self.depth,self.now)
        self.assertIn("Combined bid unavailable",report())
        self.depth.latest["42"]=Depth("42",self.now,((79,130),(78,130)),((80,130),),"WS")
        self.assertFalse(other.risk.refresh(other,self.now))
        self.assertIn("4 lots total",report())
        self.assertIn("Combined bid ₹78.50 × 260",report())
        self.assertEqual(t.daily_trade_count["p2"],1)
        self.enterContext(patch.object(live,"refresh_markdown_journal"))
        self.enterContext(patch.object(journal,"LEDGER_CSV","data/ledger.csv"))
        for slot,pos in (("p2",a),("p3",b)):
            pos["pending_exit"]=dict(reason="test")
            sell=other.broker.execute(pos,"SELL",79)
            other.on_trade_exit(slot,pos["strategy_name"],close_record(pos,sell))
            if slot=="p2":
                self.assertIs(other.active_positions["p3"],b)
        rows=pd.read_csv(other.journal_path).tail(2)
        self.assertEqual(list(rows.strategy),[config.P2_STRATEGY_NAME,config.P3_STRATEGY_NAME])
        self.assertEqual(rows.exit_order_id.nunique(),2)

    def test_unified_compound_fill_restart_exit_and_guards(self):
        from src.final_e import initial, bid_value
        from config import option_charges
        from threading import RLock
        self.enterContext(patch.dict(os.environ,NFOP_NINE="1"))
        self.enterContext(patch.object(live,"refresh_markdown_journal"))
        self.enterContext(patch.object(live,"get_ist_now",side_effect=lambda:self.now))
        self.enterContext(patch.object(journal,"LEDGER_CSV","data/ledger.csv"))
        Path("data/final_e.json").write_text(json.dumps(initial()))
        Path("data/active_positions.json").write_text("{}")
        Path("data/trade_journal.csv").write_text(
            "date,strategy,record_type,net_pnl,exit_time,exit_order_id,entry_time\n"
            "2026-12-15,Portfolio P1,forward_paper,50000,12:00:00,old,11:00:00\n")
        t=live.LivePaperTrader("portfolio")
        t.enable_final_e()
        t.broker=self.broker()
        t.init_today_state(self.day)
        t.nine=Mock(cash=RLock())
        t.nine.free.return_value=150000
        t.notifications=[]
        self.depth.snapshot=lambda token,arrival:Depth(token,arrival,((79,130),),((80,65),(81,65)),"WS")
        pos=dict(self.position("E"),slot_key="p3",entry_p=80,strategy_name=config.P3_STRATEGY_NAME)
        with patch.object(live,"evaluate_p3_entry",return_value=pos):
            t.process_live_portfolio_pillar("p3",pd.DataFrame({"close":[25000]}),self.day,self.now,25000)
        self.assertEqual((pos["lots"],pos["lot_size"],pos["entry_order"]["filled_qty"]),(2,65,130))
        self.assertEqual(pos["entry_p"],80.5)
        self.assertEqual(pos["reserve"],10465+2*option_charges(5232.5,0,str(self.day)))
        self.depth.connected.set()
        self.depth.latest["42"]=Depth("42",self.now,((82,65),(81,65)),((83,130),),"WS")
        self.assertAlmostEqual(bid_value(pos,self.depth,self.now),65-option_charges(5232.5,5297.5,str(self.day)))
        other=live.LivePaperTrader("portfolio")
        other.enable_final_e()
        other.broker=self.broker()
        other.init_today_state(self.day)
        restored=other.active_positions["p3"]
        self.assertEqual(restored["lots"],2)
        from src.paper_execution import validate_open_fill
        validate_open_fill(restored)
        for field in ("lots","reserve","lot_size"):
            with self.assertRaises(ValueError):
                validate_open_fill(dict(restored,**{field:1}))
        restored["pending_exit"]=dict(reason="test")
        self.depth.snapshot=lambda token,arrival:Depth(token,arrival,((110,130),),((111,130),),"WS")
        sell=other.broker.execute(restored,"SELL",110)
        self.assertEqual(sell["filled_qty"],130)
        closed=close_record(restored,sell)
        fees=2*option_charges(5232.5,7150,str(self.day))
        self.assertEqual(closed["charges"],fees)
        self.assertEqual(closed["net_pnl"],3835-fees)
        other.on_trade_exit("p3",config.P3_STRATEGY_NAME,closed)
        self.assertFalse(other.risk.error)
        self.assertEqual(other.risk.state["daily"],closed["net_pnl"]/2)
        self.assertFalse(other.risk.reason())
        self.assertEqual(other.risk.booked_pnl,50000)
        self.assertAlmostEqual(other._available_option_equity(),150000-restored["reserve"])
        self.now+=timedelta(minutes=1)
        self.assertFalse(other.risk.refresh(other,self.now))
        self.assertAlmostEqual(other.risk.booked_pnl,50000+closed["net_pnl"])
        self.assertAlmostEqual(other._available_option_equity(),150000+closed["net_pnl"])

    def test_e_depth_to_journal_and_cold_restart(self):
        from src.final_e import initial
        self.enterContext(patch.object(live, "refresh_markdown_journal"))
        self.enterContext(patch.object(live, "get_ist_now", side_effect=lambda: self.now))
        self.enterContext(patch.object(journal, "LEDGER_CSV", "data/ledger.csv"))
        Path("data/final_e.json").write_text(json.dumps(initial()))
        Path("data/trade_journal.csv").write_text("date,strategy,record_type,net_pnl\n")
        Path("data/active_positions.json").write_text("{}")
        t = live.LivePaperTrader("portfolio")
        t.enable_final_e()
        t.broker = self.broker()
        t.init_today_state(self.day)
        self.assertFalse(t.risk.refresh(t, self.now))
        pos = self.position("E")
        apply_entry(pos, t.broker.execute(pos, "BUY", 80, free_cash=t.capital))
        self.assertTrue(pos["deadline"].endswith("09:15:00"))
        t.active_positions["p2"] = pos
        t.save_active_positions()
        self.now = datetime.fromisoformat(pos["deadline"])
        self.assertTrue(t.note_bid(pos, self.now, None))
        self.price = 85.
        closed = close_record(pos, t.broker.execute(pos, "SELL", None))
        t.on_trade_exit("p2", config.P2_STRATEGY_NAME, closed)
        self.assertEqual(t.risk.state["daily"], closed["net_pnl"])
        self.assertFalse(t.risk.error)
        self.assertIn("Final E",card("E",self.now.date()))
        other = live.LivePaperTrader("portfolio")
        other.enable_final_e()
        other.init_today_state(self.now.date())
        self.assertEqual(other.swing_exit_day,self.now.date())
        other.risk.refresh(other,self.now)
        self.assertEqual(other.risk.state["daily"],closed["net_pnl"])
        self.assertFalse(Path("data/trade_journal_b.csv").exists())
        Path("data/sent_alerts.json").write_text("{}")
        self.assertEqual(len(health.final_report([],strict=True).split("closing audit")),2)

    def test_e_handoff_digest(self):
        from src.final_e import initial
        from hashlib import sha256
        path = Path("data/final_e.json")
        path.write_text(json.dumps(initial()))
        t = live.LivePaperTrader("portfolio")
        t.enable_final_e()
        state = dict(previous="old",orders=[],risk_sha256=sha256(path.read_bytes()).hexdigest())
        with patch.object(handoff,"_resume",return_value="resumed"):
            self.assertEqual(handoff.resume(t,state),"resumed")
            path.write_text("{}")
            with self.assertRaisesRegex(RuntimeError,"risk checkpoint mismatch"):
                handoff.resume(t,state)

    def test_status_needs_fresh_executable_depth(self):
        from src.paper_books import bid_mark
        from src.notifications import telegram_interactive_bot as tg
        pos = self.position("A")
        pos.update(lot_size=65,cost=5200,entry_order={"order_id":"test"},
                   entry_p=80,sl_p=60,tp_p=120)
        self.depth.connected.set()
        self.depth.latest["42"] = Depth("42",self.now,((84,65),),((85,65),),"WS")
        self.assertIn("Est. net",bid_mark(pos,self.depth,self.now))
        self.assertIn("unavailable",bid_mark(pos,self.depth,self.now+timedelta(minutes=1)))
        self.depth.latest["42"] = Depth("42",self.now,((84,64),),((85,65),),"WS")
        with patch.object(tg,"get_ist_now",return_value=self.now), \
             patch.object(tg,"load_live_active_positions",return_value={"p2":pos}):
            self.assertIn("unavailable",tg.format_live_status_card(self.depth)[0])
        self.assertIn("unavailable",bid_mark(pos,None,self.now))

    def test_irreversible_guard_and_reserve(self):
        pos = self.position("B")
        broker = self.broker()
        with patch.dict(os.environ,ALLOW_REAL_ORDERS="1"), self.assertRaises(RuntimeError):
            broker.execute(pos,"BUY",80,free_cash=38000)
        self.price = 92
        self.assertIsNone(broker.execute(pos,"BUY",92,free_cash=38000))
        self.assertIn("budget",broker.last_rejection)
        self.assertTrue(broker.execute(self.position("A"),"BUY",92,free_cash=38000))
        self.now += timedelta(minutes=1)
        self.assertIsNone(broker.execute(pos,"BUY",80,free_cash=38000))
        self.assertIn("deadline",broker.last_rejection)

    def test_fill_exit_restart_and_pause(self):
        for engine in self.a.books():
            engine.broker = self.broker()
            pos = self.position(engine.book)
            apply_entry(pos,engine.broker.execute(pos,"BUY",80,free_cash=38000))
            engine.active_positions["p2"] = pos
            engine.save_active_positions()
        self.assertTrue(Path("data/paper_orders_b.jsonl").exists())
        self.assertTrue(self.a.active_positions["p2"]["deadline"].endswith("15:15:00"))
        self.assertTrue(pos["deadline"].endswith("09:15:00"))
        self.now = datetime.fromisoformat(pos["deadline"])
        self.assertFalse(self.b.note_bid(pos,self.now-timedelta(seconds=1),80))
        self.assertTrue(self.b.note_bid(pos,self.now,None))
        self.price = 85.
        sell = self.b.broker.execute(pos,"SELL",None)
        closed = close_record(pos,sell)
        self.b.on_trade_exit("p2",config.P2_STRATEGY_NAME,closed)
        self.assertFalse(Path(self.a.journal_path).exists())
        self.assertFalse(Path("data/trade_journal.md").exists())
        self.assertTrue(json.loads(Path(self.a.position_path).read_text())["p2"])
        self.assertIn("1 closed",card("B",self.now.date()))
        other = live.LivePaperTrader("portfolio",book="B")
        other.init_today_state(self.now.date())
        self.assertEqual(other.swing_exit_day,self.now.date())
        self.assertEqual(other.daily_trade_count["p2"],0)
        self.assertGreater(other._available_option_equity(),100000)
        self.assertEqual(self.a._available_option_equity(),100000)
        other.broker = self.broker()
        other.feed = CandleFeed(Mock())
        other._scan_pillar("p2",pd.DataFrame(),self.now.date(),self.now.replace(hour=15,minute=0),25000)
        self.assertIn("Pause",Path("data/paper_scans_b.jsonl").read_text())
        self.assertEqual(other.feed.book,"A")

    def test_brief_bid_crossing_survives_busy_poll_for_both(self):
        stamp = self.now+timedelta(seconds=1)
        for engine in self.a.books():
            engine.broker = self.broker()
            pos = self.position(engine.book)
            pos.update(entry_order={"order_id":engine.book},entry_p=80,sl_p=60,tp_p=120,
                       deadline="2026-12-17T09:15:00")
            engine.active_positions["p2"] = pos
            engine._track_open("p2",pos)
        self.depth.transfer["42"].extend([(stamp,58),(stamp+timedelta(seconds=1),80)])
        for engine in self.a.books():
            pos = engine.active_positions["p2"]
            with patch.object(engine.broker,"execute",return_value=None):
                engine._check_depth_exit("p2",pos,stamp+timedelta(seconds=2))
            self.assertEqual(pos["pending_exit"]["reference"],58)

    def test_both_accounts_must_match_handoff(self):
        for engine in self.a.books():
            engine.active_positions["p2"] = dict(contract=dict(token=engine.book),
                                                 entry_order=dict(order_id=engine.book))
        self.assertEqual(handoff.account_tokens(self.a),{"A","B"})
        state = dict(previous="old",orders=["A"],shadow_orders=["wrong"],shadow_last_scan={})
        with patch.object(handoff,"_resume",return_value="ok") as resume:
            with self.assertRaises(RuntimeError):
                handoff.resume(self.a,state)
            resume.assert_not_called()
            state["shadow_orders"] = ["B"]
            handoff.resume(self.a,state)
            self.assertEqual(resume.call_count,2)
            self.assertEqual(resume.call_args.args[1]["orders"],["B"])

    def test_signal_ranking_and_open_interest(self):
        sig = self.now-timedelta(minutes=1)
        feed = CandleFeed(Mock())
        feed.depth = self.depth
        chain = {}
        for k,price,vol in [(25000,85,500),(25050,88,300),(25100,90,100),(25150,70,3000)]:
            contract = dict(token=str(k),lotsize=65)
            self.depth.boundaries[str(k)] = ((sig,price,sig,vol,11000),(self.now,price,self.now,vol,0))
            frame = pd.DataFrame(dict(open=[price-2,price,price],low=[price-3,price-1,price],
                                      high=[price-1,price+1,price],close=[price-2,price,price],
                                      volume=[100,vol,100000 if price==90 else 1]),
                                 index=[sig-timedelta(minutes=1),sig,self.now])
            chain[k] = frame,str(k),"WS",contract
        feed.chain = Mock(return_value=chain)
        def choose(target=None):
            feed.scan = dict(received=4,liquid=0)
            return select_real_portfolio_strike(feed,self.day,25000,sig,"CE",
                min_prem=65 if target else 80,max_budget=6000 if target else 9500,
                target_prem=target,require_opt_vwap=True,require_live_contract=True)["strike"]
        self.assertEqual(choose(),25100)
        self.assertEqual(choose(85),25000)
        feed.book = "B"
        self.assertEqual(choose(),25000)
        self.assertEqual(choose(85),25050)
        del self.depth.boundaries["25000"]
        self.assertEqual(choose(),25050)
        self.assertEqual(feed.scan["oi_rejected"],1)

    def test_unique_dual_scan_counts_and_handover(self):
        from src import paper_watch as watch
        def event(book,minute):
            return dict(book=book,time=f"{health.DAY}T{minute}:00",slot="p4",reason="No reclaim")
        records = [event("B","10:05"),event("A","10:15"),event("B","10:25"),event("B","10:25")]
        with patch.object(health,"orders",return_value=records):
            self.assertEqual(health.scan_counts("B"),"0/0/0/1")
        marker = dict(owner="1-1",day=health.DAY,previous="2-1",slot="afternoon",
                      orders=["a"],shadow_orders=["b","c"])
        msg,_ = watch.inspect("handover",{"1-1"},marker)
        self.assertIn("🅱️ 2",msg)
        row = dict(context="paper/scanner/1-1",state="success",
                   description=f"{self.now.isoformat()} 6/1/1/0|6/0/1/0 ok")
        with patch.object(health,"github",return_value=[row]):
            msg,_ = watch.progress("swings",marker,[dict(id=1,run_attempt=1,head_sha="test")],self.now)
        self.assertIn("missing or flagged for 🅱️",msg)

    def test_first_telegram_failure_does_not_suppress_second(self):
        with patch.dict(os.environ,TELEGRAM_BOT_TOKEN="offline",TELEGRAM_CHAT_ID="42"), \
                patch.object(health.requests,"post",side_effect=health.requests.RequestException) as post:
            with self.assertRaises(RuntimeError):
                health.telegram(["original","pause"])
            self.assertEqual([c.kwargs["json"]["text"] for c in post.call_args_list],["original","pause"])

    def test_telegram_ids_and_reports(self):
        with patch.object(notifier,"send_telegram_alert") as send:
            for engine in self.a.books():
                notifier.send_trade_entry_alert(config.P2_STRATEGY_NAME,spot=25000,strike="TEST",
                    opt_type="CE",entry_p=80,time_str="15:00:02",portfolio=engine.book)
            a,b = send.call_args_list
            self.assertEqual("B:"+a.kwargs["alert_key"],b.kwargs["alert_key"])
            self.assertIn("Pause",b.args[0])
        for engine in self.a.books():
            Path(engine.journal_path).write_text("date,strategy,net_pnl\\n")
            Path(engine.position_path).write_text("{}")
        Path("data/sent_alerts.json").write_text("{}")
        self.enterContext(patch.object(health,"accounts",return_value="AB"))
        reports = health.final_report([])
        self.assertEqual(len(reports),2)
        self.assertIn("Original",reports[0])
        self.assertIn("Pause",reports[1])
        self.enterContext(patch.object(health,"DAY",str(self.day)))
        with patch.dict(os.environ,NFOP_SESSION="morning"), patch.object(health,"telegram") as send:
            monitor = health.FeedMonitor(self.depth)
            send.side_effect = [None,RuntimeError("offline"),None]
            now = self.now.replace(hour=9,minute=20)
            with self.assertRaises(RuntimeError):
                monitor.tick(now)
            monitor.tick(now)
            self.assertEqual(send.call_count,3)
            self.assertIn("Original",send.call_args_list[0].args[0])
            self.assertIn("Pause",send.call_args_list[2].args[0])
