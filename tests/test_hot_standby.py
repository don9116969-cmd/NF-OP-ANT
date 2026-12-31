import os
import unittest
from datetime import datetime, timedelta
from threading import Lock
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch
import pandas as pd
from src import standby as hot
from src.cloud_health import unified_coverage
from src.data.paper_depth import Depth, MarketDepth
from src.data.upstox_primary import UpstoxReader, Response, IST
from src.growth import hybrid
from src.growth.book_audit import attach
from src.paper_handoff import Shift


class HotStandbyTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, NFOP_NINE="1",TRADING_MODE="PAPER",
            ALLOW_REAL_ORDERS="0",NFOP_DATA_PROVIDER="UPSTOX",STOP_PAPER="0",
            UPSTOX_ANALYTICS_TOKEN="test"))
        self.now = datetime(2026,12,29,13,2,24)
        self.depth = MarketDepth(Mock(),live=True)
        self.depth.connected.set()
        self.depth.latest["7"]=Depth("7",self.now,((100.,65),),((101.,65),(102.,65)),"WS")
        self.pos=dict(contract=dict(token="7",symbol="OLD",expiry_date="2026-12-29"),
                      direction="SHORT",opt_type="SHORT",lot_size=65,lots=1,
                      entry_time=self.now,entry_p=110.,symbol="OLD",sl_p=115.)

    def test_transfer_requires_all_lots_and_correct_side(self):
        p=dict(contract=dict(token="7"),entry_order=dict(filled_qty=65))
        self.assertFalse(hot.executable(self.depth,dict(p2=p,p3=p),{},None,self.now))
        self.assertFalse(hot.executable(self.depth,dict(p2=p),dict(x=dict(token="7",lots=1,lot=65)),None,self.now))
        self.assertTrue(hot.executable(self.depth,{},{},dict(self.pos,lots=2),self.now))
        self.assertFalse(hot.executable(self.depth,{},{},self.pos,self.now+timedelta(seconds=5)))

    def test_busy_or_stale_owner_never_releases(self):
        nine=Mock()
        nine.transferring.return_value=False
        nine.store.failed=False
        nine.engine.jobs=nine.engine.offers={}
        nine.futures.job=None
        nine.futures.lagging=False
        nine.state={"f1":{"cursor":"2026-12-29T13:00:00"}}
        t=NS(nine=nine)
        self.assertTrue(hot.guarded(t,self.now))
        self.assertFalse(hot.guarded(t,self.now.replace(minute=5)))
        self.assertFalse(hot.guarded(t,self.now.replace(minute=7)))
        nine.futures.job=object()
        self.assertFalse(hot.guarded(t,self.now))
        nine.futures.job=None
        nine.engine.offers={"active":1}
        self.assertFalse(hot.guarded(t,self.now))

    def test_gap_retries_then_invalidates_on_reconnect(self):
        live=Mock()
        live.seed.return_value=pd.DataFrame(dict(timestamp=[datetime(2026,12,28,15,29)]))
        s=hot.Standby(NS(feed=live,broker=NS(depth=self.depth),smart_api=Mock()))
        first=self.now.replace(hour=9,minute=15,second=0)
        rows={first+i*hot.MIN:(1,2,1,1,0) for i in range(227)}
        def candles(token,start,end,exchange):
            s.feed.prefix[token,start]=rows.copy()
            return rows
        s.feed.candles=Mock(side_effect=candles)
        s.feed.download=Mock(side_effect=[{},rows])
        with patch.object(hot,"future_token",return_value="7"):
            self.assertFalse(s.prepare(self.now))
            self.assertIsNone(s.verified(self.now))
            s.retry=0
            self.assertTrue(s.prepare(self.now))
            self.assertEqual(len(s.verified(self.now)),227)
            self.assertTrue(s.prepare(self.now))
            self.assertEqual(s.feed.download.call_count,2)
            self.depth.growth_minutes.reset()
            self.assertIsNone(s.verified(self.now))

    def test_crash_recovery_only_claims_completed_owner(self):
        shift=Shift.__new__(Shift)
        shift.identity="2-1"
        shift.slot="afternoon"
        shift.day="2026-12-29"
        with patch("src.paper_handoff.refresh",return_value=dict(day=shift.day,owner="1-1",slot="morning")), \
             patch("src.paper_handoff.publish") as publish,patch("src.paper_handoff.ist_now",return_value=self.now):
            shift.alive=Mock(return_value=True)
            self.assertEqual(shift.admit(),"standby")
            publish.assert_not_called()
            shift.alive.return_value=False
            self.assertEqual(shift.admit(),"recovery")
            publish.assert_called_once()

    def test_observed_costs_separate_from_model(self):
        p=dict(self.pos,net_pnl=90)
        attach(self.depth,p,True,self.now)
        attach(self.depth,p,False,self.now)
        self.assertEqual(p["entry_depth"]["price"],100.)
        self.assertEqual(p["exit_depth"]["price"],101.)
        self.assertLess(p["quoted_net_pnl"],-65)
        self.assertEqual(p["net_pnl"],90)
        p=dict(self.pos,lots=2)
        attach(self.depth,p,True,self.now)
        attach(self.depth,p,False,self.now)
        self.assertNotIn("quoted_net_pnl",p)

    def test_history_outage_expiry_exit_only_on_executable_quote(self):
        f=hybrid.Futures.__new__(hybrid.Futures)
        f.store=NS(lock=Lock())
        f.tape=NS(depth=NS(depth=self.depth))
        f.trader=hybrid.Hybrid.__new__(hybrid.Hybrid)
        f.trader.smart_api=Mock()
        f.trader.active_positions={"f1":self.pos}
        f.trader.save_active_positions=Mock()
        f._cycle=Mock(side_effect=ConnectionError)
        now=self.now.replace(hour=15,minute=0)
        with patch.object(hybrid,"ist_now",return_value=now), patch.object(hybrid,"_get_ist_now",return_value=now), \
             patch.object(hybrid,"send_futures_exit_alert"), patch.object(hybrid,"get_active_futures_contract") as lookup, \
             patch.object(hybrid,"log_futures_trade_to_journal") as log, patch.object(hybrid,"snapshot",return_value={}):
            with self.assertRaises(ConnectionError):f.cycle(now.date())
            log.assert_not_called()
            self.depth.latest["7"]=Depth("7",now,((100.,65),),((101.,65),),"WS")
            f.cycle(now.date())
            log.assert_called_once()
            self.assertIsNone(f.trader.active_positions["f1"])
            lookup.assert_not_called()

    def test_f1_coverage_does_not_infer_earlier_completions(self):
        stats=dict(mode="unified",f1=dict(cursor="2026-12-29T15:25:00"),
                   f1_observed={"2026-12-29T13:00:00":self.now.isoformat()})
        lines=unified_coverage(stats,"2026-12-29")
        self.assertIn("F1 updates 1/75 · ≥60s 1 · unverified 74"," ".join(lines))

    def test_late_open_uses_only_current_exchange_minute(self):
        now=self.now.replace(minute=0)
        with patch("src.data.upstox_primary.held_contracts",return_value=[]):
            reader=UpstoxReader(Mock(),lambda:now)
        reader.depth=self.depth
        msg=Response(type=1,ts=int(now.replace(tzinfo=IST).timestamp()*1000))
        entry=msg.feeds.add(key="NSE_INDEX|Nifty 50")
        entry.value.full.index.ltpc.ltp=25100
        bars=entry.value.full.index.bars.ohlc
        for stamp,price in [(msg.ts-84000,24000),(msg.ts-24000,25000)]:
            bars.add(interval="I1",ts=stamp,open=price,high=25200,low=23000)
        reader.packet(msg.SerializeToString(),{entry.key:hot.SPOT})
        self.assertEqual(reader.opens[hot.SPOT],(now.replace(second=0),25000))

    def test_remote_retry_preserves_independent_risk_block(self):
        from src.nine import Nine, Store
        from threading import Event
        lane=Nine.__new__(Nine)
        lane.store=Store()
        lane.messages=Mock()
        lane.stop=Event()
        with patch("src.utils.git_sync.git_sync_push",side_effect=[False,True,False,True]):
            lane._publish()
            self.assertTrue(lane.store.failed)
            self.assertTrue(lane.store.dirty.is_set())
            lane._publish()
            self.assertFalse(lane.store.failed)
            lane._publish()
            lane.store.failed=True
            lane._publish()
            self.assertTrue(lane.store.failed)

    def test_transfer_confirmation_rejects_wrong_or_stale_scanner(self):
        from src.paper_handoff import scanner_ack
        state=dict(owner="42-1",since=self.now.isoformat())
        row=dict(context="paper/scanner/42-1",state="success",
                 description="2026-12-29T13:02:00 0/0/0/0~Growth_8/8_F1_13:00 ok")
        self.assertTrue(scanner_ack([row],state,self.now))
        self.assertFalse(scanner_ack([row],state,self.now+timedelta(minutes=3)))
        self.assertFalse(scanner_ack([dict(row,state="failure"),row],state,self.now))
        self.assertFalse(scanner_ack([dict(row,context="paper/scanner/42-2")],state,self.now))

    def test_midnight_empty_archive_requires_exact_prior_day(self):
        now=datetime(2026,12,30,0,30)
        p=dict(exchange="NSE",symboltoken=hot.SPOT,interval="ONE_MINUTE",
               fromdate="2026-12-29 09:15",todate="2026-12-29 15:29")
        row=["2026-12-29T15:29:00+05:30",10,11,9,10,0,0]
        old=["2026-12-28T15:29:00+05:30",18,19,17,18,0,0]
        with patch("src.data.upstox_primary.held_contracts",return_value=[]):
            reader=UpstoxReader(Mock(),lambda:now)
            reader.feed.get=Mock(side_effect=[dict(candles=[]),dict(candles=[old]),dict(candles=[row,old])])
            self.assertEqual(reader.getCandleData(p)["data"],[row[:6]])
            self.assertEqual(reader.feed.get.call_count,3)
            now=datetime(2026,12,30,10,30)
            reader.feed.get=Mock(return_value=dict(candles=[]))
            self.assertEqual(reader.getCandleData(p)["data"],[])
            reader.feed.get.assert_called_once()

    def test_missing_prior_session_with_live_tail(self):
        now=datetime(2026,12,30,13,2)
        params=dict(exchange="NSE",symboltoken=hot.SPOT,interval="ONE_MINUTE",
                    fromdate="2026-12-21 09:15",todate="2026-12-30 13:01")
        with patch("src.data.upstox_primary.held_contracts",return_value=[]):
            reader=UpstoxReader(Mock(),lambda:now)
        reader.reserve=Mock()
        prior=self.now.replace(hour=9,minute=15,second=0)
        rows=[[(prior+i*hot.MIN).isoformat()+"+05:30",10,11,9,10,0] for i in range(375)]
        reader.reserve.candles.return_value={"data":rows}
        tail=("2026-12-30T13:01:00+05:30",(12,13,11,12,0,0))
        reader._rows=Mock(return_value=[tail])
        data=reader.getCandleData(params)["data"]
        self.assertEqual(data[:-1],rows)
        self.assertEqual(data[-1],[tail[0],*tail[1][:5]])
        reader._rows.return_value=[(rows[0][0],(10,11,9,11,0,0)),tail]
        with self.assertRaisesRegex(ValueError,"conflicting"):
            reader.getCandleData(params)

    def test_first_session_after_expiry_refreshes_open_in_same_cycle(self):
        import tempfile
        from pathlib import Path
        api=Mock()
        tape=Mock()
        state={"active_symbol":"OLD","expiry_date":"2026-12-29"}
        contract=dict(token="8",symbol="JAN",lotsize=65,expiry_date="2027-01-25")
        first=datetime(2026,12,30,9,15)
        def download(api,local_file,**kw):
            t=first if kw.get("tape") is tape else self.now
            frame=pd.DataFrame({"timestamp":[t]})
            frame.to_csv(local_file,index=False)
            return frame
        with tempfile.TemporaryDirectory() as directory,patch.object(hybrid,"sync_and_update_candles",side_effect=download), \
                patch("src.utils.journal_manager.load_futures_state",return_value=state), \
                patch("src.utils.journal_manager.save_futures_state"), \
                patch.object(hybrid,"get_active_futures_contract",return_value=contract), \
                patch.object(hybrid,"POSITION",Mock(read_bytes=lambda:b'{"f1":null}')):
            df,_=hybrid.sync_futures_candles(api,first.date(),str(Path(directory)/"candles.csv"),tape=tape)
            self.assertEqual(df.iloc[-1].timestamp,first)
            tape.watch.assert_called_once_with("8",65)

    def test_dated_watch_audits_without_repeating_prior_digest(self):
        from src import paper_watch as watch
        with patch.dict(os.environ,FULL_WATCH="true"),patch.object(watch.health,"telegram") as send, \
                patch.object(watch.health,"report_delivered",return_value=True), \
                patch.object(watch.health,"day_runs",return_value=[]), \
                patch.object(watch.health,"final_report",return_value="full evidence") as audit:
            watch.check("report")
            audit.assert_called_once_with([],strict=True)
            send.assert_not_called()

    def test_late_bank_check_detects_missing_final_signal(self):
        from src import paper_watch as watch
        marker=dict(owner="10-1")
        runs=[dict(id=10,run_attempt=1,head_sha="abc")]
        row=dict(context="paper/scanner/10-1",state="success",
                 description="2026-12-29T15:18:00 6/1/1/0~Growth_12/13_F1_15:15 ok")
        with patch.object(watch.health,"github",return_value=[row]):
            msg,_=watch.progress("bank",marker,runs,self.now.replace(hour=15,minute=19))
            self.assertIn("missing",msg)

    def test_preopen_separates_empty_primary_and_backup(self):
        now=datetime(2026,12,30,8,54)
        with patch("src.data.upstox_primary.held_contracts",return_value=[]):
            reader=UpstoxReader(Mock(),lambda:now)
        reader.depth=self.depth
        reader.reserve=Mock()
        reader.reserve.candles.return_value={"data":[None]*375}
        reader._rows=Mock(side_effect=[[],TimeoutError()])
        reader.check_previous_session()
        self.assertIn("2026-12-29",reader.preopen)
        self.assertIn("Upstox 0/TimeoutError",reader.preopen)
        self.assertIn("Angel One 375/375",reader.preopen)
        self.assertEqual(reader.reserve.candles.call_count,2)
        now=now.replace(hour=9,minute=15)
        reader.check_previous_session()
        self.assertEqual(reader._rows.call_count,2)
