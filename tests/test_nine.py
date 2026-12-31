"""Integration tests. No API login, orders, Git writes or Telegram messages."""
import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch, Mock
from types import SimpleNamespace

from src.nine import Nine, available, Store, summary, scans, GrowthDepth
from src.growth.state import initial, load
from src.growth.engine import buy
from src.data.paper_depth import MarketDepth, Depth
from src.paper_execution import PaperBroker
from src.paper_handoff import resume
from src.utils.git_sync import git_sync_push


class UnifiedTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ,NFOP_NINE="1",TRADING_MODE="PAPER",ALLOW_REAL_ORDERS="0",GITHUB_ACTIONS="false"))
        # Like CI, run without the owner's real journal or credentials.
        from contextlib import chdir
        from src.nine import FILES
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        data=Path("data")
        data.mkdir()
        self.enterContext(patch("src.utils.journal_manager.DATA_DIR",str(data.resolve())))
        for name in FILES:
            Path(name).touch()
        (data/"growth.json").write_text(json.dumps(initial()))
        (data/"active_positions.json").write_text("{}")
        (data/"trade_journal.csv").write_text("date,strategy,record_type,net_pnl,exit_time\n")
        (data/"futures_state.json").write_text(json.dumps(dict(
            last_1m_bar="2026-12-21T15:25:00",active_symbol="TESTFUT")))
        (data/"hybrid_position.json").write_text(json.dumps(dict(
            f1=dict(symbol="TESTFUT",hybrid_165=True,direction="LONG",lots=1,contract=dict(token="123",symbol="TESTFUT"),
                    entry_p=25000,sl_p=24900,lot_size=65))))
        (data/"futures_journal.csv").write_text(
            "date,record_type,net_pnl,symbol,direction\n2026-12-21,forward_paper,25,TESTFUT,LONG\n")
        self.now=datetime(2026,12,22,10,18)
        self.depth=MarketDepth(Mock(),live=True)
        self.trader=SimpleNamespace(book="E",broker=PaperBroker(self.depth),smart_api=Mock(),
                    receipt={},feed=Mock(history_error=None),shift=None,
                    _available_option_equity=lambda:100000.,_deployed_option_capital=lambda:0.)

    def test_no_master_at_open_preserves_both_exit_subscriptions(self):
        import live_paper_trader as live
        from src.data import real_option_feed as feed
        api = Mock()
        api.generateSession.return_value = dict(status=True,data=dict(jwtToken="fixture",feedToken="fixture"))
        position = dict(entry_order="saved",contract=dict(token="456"))
        Path("data/active_positions.json").write_text(json.dumps(dict(p3=position)))
        seen = []
        def start(depth,*args):
            seen.append(set(depth.transfer))
        with patch.dict(os.environ, ANGEL_API_KEY="fixture", ANGEL_CLIENT_CODE="fixture",
                        ANGEL_PASSWORD="fixture", ANGEL_TOTP_SECRET="JBSWY3DPEHPK3PXP",
                        NFOP_SESSION="morning"), patch.object(live,"SmartConnect",return_value=api), \
                patch.object(live,"get_ist_now",return_value=self.now.replace(hour=9,minute=15)), \
                patch.object(MarketDepth,"start",start), patch.object(feed,"start_discovery") as discover, \
                patch.object(live.LiveFeed,"warm",side_effect=feed.DiscoveryPending()):
            trader = live.LivePaperTrader("portfolio")
            trader.position_path = "data/active_positions.json"
            trader.enable_final_e()
            self.assertTrue(trader.connect_angel_one())
            discover.assert_called_once()
            self.assertEqual(seen,[{"123","456"}])
            owner = Nine(self.trader)
            self.assertEqual(owner.futures.tape.f1_token,"123")
            self.assertIn("123", self.depth.priority)
            owner.futures.pool.shutdown()
            owner.engine.worker.shutdown()

    def test_history_only_failure_keeps_independent_f1_but_quote_gap_blocks(self):
        self.trader.receipt=dict(previous=True,since=self.now.isoformat())
        self.trader.feed.history_error="bad minutes"
        self.trader.feed.pending_history=None
        self.trader.handoff_verified=False
        for ready in (True,False):
            self.trader.handoff_quotes_verified=ready
            owner=Nine(self.trader)
            self.addCleanup(owner.engine.worker.shutdown)
            self.addCleanup(owner.futures.pool.shutdown)
            self.assertEqual(owner.store.failed,not ready)
            self.assertFalse(self.trader.handoff_verified)

    def test_reserved_cash_across_books_no_futures_cross_funding(self):
        s=initial()
        s['f1']={'balance':10000000}
        self.assertEqual(available(self.trader,s),100000)
        s['growth']['positions']['BN1']={'reserved':15000}
        self.trader._deployed_option_capital=lambda:20000
        self.assertEqual(available(self.trader,s),80000)
        self.assertEqual(available(self.trader,s,"BN1"),60000)
        s["growth"]["history"]=[dict(strategy="NIFTY",net=500),dict(strategy="Buffer",net=-800)]
        s["growth"]["balance"]-=300
        self.assertEqual(available(self.trader,s,"P3"),80500)
        self.assertEqual(available(self.trader,s,"E4"),59200)
        with self.assertRaises(ValueError):available(self.trader,s,"F1")
        self.trader._available_option_equity=lambda:-50000
        self.assertEqual(available(self.trader,s),0)
        s["growth"]["balance"]=float("nan")
        with self.assertRaises(ValueError):available(self.trader,s)

    def test_quote_and_buy_limit_including_fee_reserve(self):
        q=Depth("17",self.now,((399,30),),((400,30),),"WS")
        self.depth.connected.set()
        self.depth.latest["17"]=q
        view=GrowthDepth(self.depth)
        self.assertIs(view.live_quote("17",self.now),q)
        self.assertIsNone(view.live_quote("17",self.now+timedelta(milliseconds=1)))
        book=initial()["growth"]
        c=dict(slot="BN1",price=400,token="17",lot=30,symbol="TESTCE",strike=60000,
               side="CE",liq=40000,expiry="2026-12-29")
        self.assertIsNone(buy(book,c,q,self.now,12119))
        self.assertEqual(buy(book,c,q,self.now,12120)['reserved'],12120)

    def test_owner_start_stop_and_reload(self):
        folder=Path(self.enterContext(tempfile.TemporaryDirectory()))
        now=self.now.replace(hour=9,minute=10)
        self.enterContext(patch("src.nine.ist_now",return_value=now))
        self.enterContext(patch("src.growth.engine.Engine.warm",return_value=Mock(done=lambda:True)))
        self.enterContext(patch("src.notifications.notifier.send_telegram_alert"))
        u=Nine(self.trader)
        u.store.path=folder/"growth.json"
        self.assertIs(u.engine.feed.tape.stream,self.depth.growth_minutes)
        self.assertIs(u.futures.tape,u.engine.feed.tape)
        self.assertIs(u.engine.shared_used,self.trader.broker.used)
        u.start()
        time.sleep(.3)
        u.close()
        self.assertFalse(u.thread.is_alive())
        self.assertFalse(u.sender.is_alive())
        self.assertFalse(u.store.failed)
        self.trader.smart_api.getCandleData.assert_not_called()
        s=load(u.store.path)
        self.assertEqual(s["mode"],"unified")
        self.assertIn('NIFTY Options',summary(s,now.date()))
        self.assertIn('P3',summary(s,now.date(),'/strategies'))
        self.assertIn('F1',summary(s,now.date(),'/strategies'))
        self.assertEqual(len(scans(s,now.date()).splitlines()),14)

    def test_index_local_sizing_and_premium_room(self):
        from src.growth.model import size
        b=initial()["growth"]
        for winner,other,lot in [("NIFTY","BN1",30),("BN1","NIFTY",65)]:
            b.update(balance=225000,history=[dict(strategy=winner,net=150000)],
                     positions={winner:dict(premium=16000,reserved=16120)})
            self.assertEqual(size(b,other,"2026-12-22",80,lot,20000,shared_free=75000),1)

    def test_three_accounts_dashboard_and_exports(self):
        from src.notifications import telegram_interactive_bot as bot
        from src.notifications.notifier import get_main_keyboard_markup
        from src.portfolios import COMMANDS
        from src.growth.model import enter,settle
        keys=get_main_keyboard_markup()["keyboard"]
        self.assertEqual(len(keys),6)
        self.assertEqual(len({COMMANDS[k["text"].lower()] for row in keys for k in row}),12)
        s=initial()
        s.update(f1=dict(balance=350025,position=None,history=[dict(exit="2026-12-21",net=25)]),audit={})
        b=s["growth"]
        for slot,price in [("NIFTY",90),("E4",70)]:
            enter(b,slot,"2026-12-22 10:00","CE",25000,"2026-12-29",30,80,12000)
            settle(b,slot,"2026-12-22 10:01",price,"test")
        day=self.now.date()
        for key,trade in zip(("nifty","banknifty"),b["history"]):
            card=summary(s,day,"/"+key)
            self.assertIn(f"Today ₹{trade['net']:+,.2f}",card)
        self.assertIn(f"₹{525025+sum(r['net'] for r in b['history']):,.2f}",summary(s,day))
        for name in ("JOURNAL_CSV_FILE","FUTURES_JOURNAL_CSV_FILE"):
            self.enterContext(patch.object(bot,name,"data/"+("futures_journal.csv" if name.startswith("FUT") else "trade_journal.csv")))
        self.enterContext(patch("src.nine.load",return_value=s))
        docs={}
        def capture(chat,file,caption):
            docs[Path(file).stem]=Path(file).read_text(encoding="utf-8-sig").splitlines()
            return True
        with patch.object(bot,"reply_telegram_document",side_effect=capture):
            bot.send_journal_files("test")
        self.assertEqual({k:len(v) for k,v in docs.items()},dict(nifty_paper=2,banknifty_paper=2,futures_paper=2))
        self.assertIn("Cond60",docs["nifty_paper"][1])
        self.assertIn("BANKNIFTY",bot.format_journal_paginated_card()[0])
        Path("data/active_positions.json").write_text(json.dumps({"p3":dict(entry_p=80,cost=5200,contract={"token":"17"},lot_size=65)}))
        self.assertIn("P&L unavailable",summary(s,day))
        self.depth.connected.set()
        self.depth.latest["17"]=Depth("17",self.now,((81,65),),((82,65),),"WS")
        self.assertIn("Bid ₹81",summary(s,day,"/nifty",self.depth,self.now))
        self.assertNotIn("Bid ₹81",summary(s,day,"/banknifty",self.depth,self.now))

    def test_paper_keyboard_routes_and_futures_alert(self):
        from src.notifications import telegram_interactive_bot as bot, notifier
        from src.portfolios import BUTTONS
        s=initial()
        s.update(f1=dict(balance=350000,position=None,history=[],cursor="2026-12-22 10:15"),audit={})
        self.enterContext(patch("src.nine.load",return_value=s))
        self.enterContext(patch.object(bot,"get_or_detect_chat_id",return_value="42"))
        self.enterContext(patch.object(bot,"get_telegram_token",return_value="mock"))
        reply=self.enterContext(patch.object(bot,"reply_telegram_message"))
        for title,cmd in BUTTONS:
            if cmd in ("/journal","/download"):continue
            reply.reset_mock()
            bot.handle_incoming_update(dict(message=dict(chat=dict(id=42),text=title)),self.depth)
            reply.assert_called_once()
            response=reply.call_args.args[1]
            self.assertNotIn("checkpoint unavailable",response)
            if cmd=="/performance":
                self.assertIn("PAPER",response)
                self.assertIn("B",response)
            if cmd=="/banknifty":
                self.assertIn("BN1",response)
                self.assertNotIn("Cond60",response)
            if cmd=="/nifty":
                self.assertIn("Cond60",response)
                self.assertNotIn("BN1",response)
        with patch.object(notifier,"send_telegram_alert") as send:
            notifier.send_futures_entry_alert("Hybrid","TESTFUT","LONG",25000,24900)
            self.assertIn("Spot stop",send.call_args.args[0])
            self.assertNotIn("SMA",send.call_args.args[0])

    def test_alert_retry_does_not_race_scanner(self):
        from src.notifications import notifier
        from threading import Event,Thread
        started,release=Event(),Event()
        def accept(*args,**kwargs):
            started.set()
            release.wait(4)
            return Mock(status_code=200,json=lambda:dict(ok=True,result=dict(message_id=123)))
        self.enterContext(patch.dict(os.environ,NFOP_SESSION="morning",TELEGRAM_BOT_TOKEN="test",TELEGRAM_CHAT_ID="42"))
        self.enterContext(patch.object(notifier,"SENT_ALERTS_FILE","data/sent_alerts.json"))
        with patch("requests.post",side_effect=accept) as post:
            thread=Thread(target=notifier.send_telegram_alert,args=("test",),kwargs={"alert_key":"NINE:test"})
            thread.start()
            try:
                self.assertTrue(started.wait(2))
                notifier.retry_pending_alerts()
                self.assertEqual(post.call_count,1)
            finally:
                release.set()
                thread.join(5)
            self.assertTrue(notifier.is_alert_already_sent("NINE:test"))
            notifier.retry_pending_alerts()
            self.assertEqual(post.call_count,1)

    def test_closing_coverage_requires_every_growth_scan_and_current_f1(self):
        from src.cloud_health import unified_coverage
        from src.growth.model import SIGNALS
        day=str(self.now.date())
        state=dict(mode="unified",audit={},f1=dict(cursor=day+"T15:25:00"))
        for m in (*range(14,285,30),*SIGNALS):
            at=self.now.replace(hour=9,minute=15)+timedelta(minutes=m)
            state["audit"][at.strftime("%Y-%m-%d %H:%M")]="no qualified setup"
        self.assertIn("13/13",unified_coverage(state,day)[0])
        state["audit"][day+" 15:14"]="awaiting quote"
        state["f1"]["cursor"]=day+"T15:20:00"
        text="\n".join(unified_coverage(state,day))
        self.assertIn("12/13",text)
        self.assertIn("15:14 Buffer",text)
        self.assertIn("F1 closing cursor unconfirmed",text)

    def test_transfer_detects_tampered_final_e_files(self):
        import hashlib
        from src.nine import FILES
        for file in ("data/active_positions.json","data/trade_journal.csv"):
            hashes={p:hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in FILES}
            Path(file).write_text("altered")
            with self.assertRaisesRegex(RuntimeError,"handoff mismatch"):
                resume(self.trader,dict(previous="owner",nine_hashes=hashes))

    def test_bad_transfer_fails_closed(self):
        with self.assertRaisesRegex(RuntimeError,"handoff mismatch"):
            resume(self.trader,{"previous":"owner","nine_hashes":{}})

    def test_real_orders_and_local_push_blocked(self):
        with patch.dict(os.environ,ALLOW_REAL_ORDERS="1"):
            with self.assertRaises(RuntimeError):Nine(self.trader)
        with patch('subprocess.run') as git:
            self.assertFalse(git_sync_push("offline"))
            git.assert_not_called()

    def test_only_ant_main_can_own_unified_paper(self):
        from src.utils.git_sync import unified_destination
        from src.paper_session import main
        with patch.dict(os.environ,GITHUB_REF="refs/heads/main",GITHUB_ACTIONS="true",
                        GITHUB_REPOSITORY="don9116969-cmd/NF-OP-ANT",GITHUB_REPOSITORY_ID="1489787536"):
            self.assertTrue(unified_destination())
            for key,value in (("GITHUB_REPOSITORY","don9116969-cmd/NF-OP"),
                              ("GITHUB_REPOSITORY_ID","1412020754"),("GITHUB_REF","refs/heads/other")):
                with patch.dict(os.environ,{key:value}),patch("subprocess.run") as git:
                    with self.assertRaisesRegex(RuntimeError,"NF-OP-ANT"):
                        main()
                    self.assertFalse(git_sync_push("wrong destination"))
                    git.assert_not_called()

    def test_invalid_cash_does_not_restart(self):
        f=Path(self.enterContext(tempfile.TemporaryDirectory()))/'bad.json'
        s=initial()
        s["growth"]["balance"]=float("nan")
        f.write_text(json.dumps(s))
        with self.assertRaises(ValueError):load(f)

    def test_standby_cannot_replay_old_bid_against_new_stop(self):
        u=Nine(self.trader)
        self.addCleanup(u.futures.pool.shutdown)
        self.addCleanup(u.engine.worker.shutdown)
        u.store.path=Path(self.enterContext(tempfile.TemporaryDirectory()))/"checkpoint.json"
        u.state.update(initial())
        t=self.now
        c=dict(slot="BN1",price=400,token="17",lot=30,symbol="TESTCE",strike=60000,
               side="CE",liq=40000,expiry="2026-12-29")
        q=Depth("17",t-timedelta(minutes=5),((399,30),),((400,30),),"WS")
        p=buy(u.state["growth"],c,q,q.timestamp)
        self.depth.track_open("17")
        self.depth.transfer["17"].extend([(t-timedelta(seconds=1),190),(t,401)])
        with patch("src.nine.ist_now",return_value=t):
            u.resume_growth(t)
        self.assertFalse(u.store.failed)
        u.engine.monitor("growth","BN1",p,t)
        self.assertFalse(p["pending"])
        self.depth.transfer["17"].extend([(t,200),(t+timedelta(milliseconds=50),402)])
        with patch("src.growth.engine.ist_now",return_value=t):
            u.engine.monitor("growth","BN1",p,t)
        self.assertEqual(p["pending"],"stop")
        self.assertEqual(load(u.store.path)["growth"]["positions"]["BN1"]["pending"],"stop")

    def test_growth_draws_shared_cash_without_changing_its_lot_schedule(self):
        from src.growth.model import size
        b=initial()["growth"]
        b["balance"]=10000
        args=(b,"BN1","2026-12-22",400,30,3000)
        self.assertEqual(size(*args),0)
        self.assertEqual(size(*args,shared_free=110000),1)
        self.assertEqual(size(*args,shared_free=10000),0)

    def test_coverage_flags_growth_and_f1_independently(self):
        u=Nine(self.trader)
        self.addCleanup(u.futures.pool.shutdown)
        self.addCleanup(u.engine.worker.shutdown)
        u.thread=Mock()
        u.thread.is_alive.return_value=True
        u.state["audit"]={}
        u.state["f1"]["cursor"]="2026-12-21T15:05:00"
        self.assertEqual(u.coverage(self.now)[1],["growth scans","F1 stale"])
        u.state["audit"]={"2026-12-22 09:29":"no qualified setup","2026-12-22 09:59":"filled WS"}
        u.state["f1"]["cursor"]="2026-12-22T10:15:00"
        self.assertEqual(u.coverage(self.now),("~Growth_2/2_F1_10:15",[]))

    def test_held_contract_and_journal_match(self):
        from src.growth.hybrid import Hybrid,snapshot,load_futures_state
        bot=Hybrid(Mock())
        f=snapshot(bot)
        self.assertAlmostEqual(f["balance"],350000+sum(r["net"] for r in f["history"]),places=2)
        self.assertEqual(f["cursor"],load_futures_state()["last_1m_bar"])
        if f["position"]:
            self.assertEqual(f["position"]["symbol"],load_futures_state()["active_symbol"])

    def owner(self):
        u=Nine(self.trader)
        self.addCleanup(u.futures.pool.shutdown)
        self.addCleanup(u.engine.worker.shutdown)
        return u

    def test_held_f1_must_be_fresh_at_handoff_and_start(self):
        from src.nine import tokens
        from src.paper_handoff import account_tokens,fresh
        from src.growth import hybrid as h
        held=json.loads(h.POSITION.read_bytes())
        held["f1"]["contract"]=dict(symbol="TESTFUT",token="58875",lotsize=65,expiry_date="2026-12-29")
        h.POSITION.write_text(json.dumps(held))
        f=Path("data/futures_state.json")
        f.write_text(json.dumps(dict(json.loads(f.read_bytes()),active_token="58875",expiry_date="2026-12-29")))
        self.trader.active_positions={}
        self.trader.nine=self.owner()
        required=account_tokens(self.trader)
        self.assertEqual(tokens(),{"58875"})
        self.assertEqual(required,tokens())
        self.depth.connected.set()
        def quote(token):return Depth(token,self.now,((25000.,65),),((25001.,65),),"WS")
        self.depth.latest["123"]=quote("123")
        self.assertFalse(fresh(self.depth,required,self.now))
        self.depth.latest["58875"]=quote("58875")
        self.assertTrue(fresh(self.depth,required,self.now))
        with patch.object(h,"get_active_futures_contract",side_effect=AssertionError("master")), patch.object(h,"sync_and_update_candles"):
            tape=Mock()
            _,contract=h.sync_futures_candles(Mock(),self.now.date(),tape=tape)
            self.assertEqual(contract["token"],"58875")
            tape.watch.assert_called_once_with("58875",65)

    def test_late_f1_boundary_and_health(self):
        u=self.owner()
        u.thread=Mock()
        now=self.now.replace(hour=15,minute=29)
        u.state["f1"]["cursor"]="2026-12-22T15:05:00"
        self.assertIn("F1 stale",u.coverage(now)[1])
        with patch.object(u.futures.pool,"submit") as submit:
            u.futures.tick(u.state,now)
            submit.assert_called_once()
            self.assertEqual(u.futures.boundary,now.replace(minute=25))
        u.state["f1"]["cursor"]="2026-12-22T15:25:00"
        self.assertNotIn("F1 stale",u.coverage(now)[1])
        u.futures.lagging=True
        self.assertIn("F1 stale",u.coverage(now)[1])

    def test_unverified_final_e_handoff_blocks_both_options_books(self):
        self.trader.receipt={"previous":"a","since":self.now.isoformat()}
        self.trader.handoff_verified=False
        u=self.owner()
        self.assertTrue(u.store.failed)
        self.assertEqual(u.free(),0)

    def test_growth_exit_loop_survives_f1_error(self):
        u=self.owner()
        u.engine.warm=Mock()
        u.futures.tick=Mock(side_effect=ValueError("bad cursor"))
        u.engine.step=Mock(side_effect=lambda now:u.stop.set())
        u.run()
        u.engine.step.assert_called_once()
        self.assertTrue(u.store.failed)

    def test_dynamic_paper_pause(self):
        u=self.owner()
        with patch.dict(os.environ,STOP_PAPER="true"):
            self.assertEqual(u.free(),0)
        with patch.dict(os.environ,STOP_PAPER="0"):
            self.assertGreater(u.free(),0)

    def test_combined_exits_filter_replay(self):
        from unittest.mock import mock_open
        data=("record_type,strategy,date,exit_time,net_pnl\n"
              "forward_paper,Portfolio P2: Example,2026-12-22,10:30:00,5\n"
              "replay,Portfolio P1: Example,2026-12-22,10:31:00,900\n")
        s=initial()
        s["growth"]["history"]=[dict(strategy="BN1",exit="2026-12-22 10:45",net=120)]
        s["f1"]=dict(history=[dict(exit="2026-12-22",exit_time="10:15:00",net=-20)])
        with patch("builtins.open",mock_open(read_data=data)):
            text=summary(s,self.now.date(),"/trades")
        self.assertLess(text.index("BN1"),text.index("Portfolio P2"))
        self.assertLess(text.index("Portfolio P2"),text.index("F1"))
        self.assertNotIn("900",text)

    def test_bad_master_download_preserves_previous_file(self):
        from src.data import real_option_feed as feed
        path=Path("data/master.json")
        previous=[dict(name="NIFTY",instrumenttype="OPTIDX",symbol="CACHED")]
        path.write_text(json.dumps(previous))
        with patch.object(feed,"SCRIP_MASTER_PATH",str(path)), patch.object(feed,"_SCRIP_CACHE",{}), \
                patch.object(feed.urllib.request,"urlopen") as request:
            request.return_value.__enter__.return_value.read.return_value=b"not json"
            with self.assertRaises(RuntimeError), patch("time.sleep"), patch("src.data.upstox_backup.download_directory",side_effect=OSError):
                feed.ensure_scrip_master(max_age_hours=0)
            self.assertEqual(request.call_count, 4)
        self.assertEqual(json.loads(path.read_text()),previous)

    def test_f1_unfinished_roll_is_not_healthy(self):
        from src.growth import hybrid as h
        import pandas as pd
        u=self.owner()
        day=self.now.date()
        u.futures.trader.active_positions["f1"]["contract"]={"expiry_date":str(day)}
        u.futures.trader.process_live_futures_f1=Mock()
        bars=pd.DataFrame({"open":[100.]})
        with patch.object(h,"sync_and_update_candles",return_value=bars), \
             patch.object(h,"sync_futures_candles",return_value=(bars,{"symbol":"TESTFUT"})), \
             patch.object(h,"ist_now",return_value=self.now.replace(hour=15)):
            with self.assertRaisesRegex(ConnectionError,"rollover"):
                u.futures.cycle(day)
