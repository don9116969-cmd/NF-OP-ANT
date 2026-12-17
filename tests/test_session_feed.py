"""Offline time, rate limit and dispatch regression tests. No broker credentials used."""
from datetime import datetime, timedelta
from pathlib import Path
import os
import tempfile
import unittest
from unittest.mock import Mock, patch
import pandas as pd

from src.data.session_feed import CandleFeed, entry_due
from src.data.real_option_feed import select_real_portfolio_strike
from src.paper_session import session
from src import cloud_health as health
from config import config
import live_paper_trader as live
import daily_result_checker as checker


class SessionTests(unittest.TestCase):
    def setUp(self):
        self.t = datetime(2026,12,14,15,0,3)
        self.seconds = 0.
        self.api = Mock()
        self.api.getCandleData.side_effect = self.read
        self.feed = CandleFeed(self.api,lambda:self.t,self.advance,lambda:self.seconds)
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.contract = self.enterContext(patch("src.data.real_option_feed.get_option_contract_by_rank",
                                              side_effect=self.lookup))
        self.enterContext(patch.object(health,"DAY","2026-12-14"))

    def advance(self,seconds):
        self.t += timedelta(seconds=seconds)
        self.seconds += seconds

    def lookup(self,date,k,side,expiry_rank=1):
        return dict(token=str(k),symbol=f"TEST{k}{side}",lotsize=65,expiry_date=date+timedelta(days=8))

    def read(self,params):
        self.advance(.7)
        end = pd.Timestamp(params["todate"])
        return dict(status=True,data=[[end.isoformat(),80.,82.,78.,80.,130]])

    def select(self):
        return select_real_portfolio_strike(self.feed,self.t.date(),25856.,datetime(2026,12,14,14,59),
                                            "PE",expiry_rank=2,min_prem=25.,max_budget=6000.,
                                            target_prem=80.,require_live_contract=True)

    def test_contract_volume_converted_once_and_cached(self):
        # The 16 Dec signal had 6 traded contracts of 65 units.
        def minute(params):
            return dict(status=True,data=[[params["todate"],84,87,83,85,6]])
        self.api.getCandleData.side_effect = minute
        for _ in range(2):
            self.assertEqual(self.select()["signal_volume"],390)
        self.assertEqual(self.feed.requests,13)
        self.assertEqual(self.feed.scan["volume_units"],390)
        self.t += timedelta(minutes=1)
        start = self.t.replace(hour=9,minute=15,second=0,microsecond=0)
        end = self.t.replace(second=0,microsecond=0)-timedelta(minutes=1)
        frame = self.feed.bars(self.lookup(self.t.date(),25950,"PE"),start,end,self.t+timedelta(seconds=4))
        self.assertEqual(frame.volume.tolist(),[390,390])

    def test_zero_and_bad_volume_never_qualify(self):
        from src.data.session_feed import nfo_quantity
        self.assertEqual(nfo_quantity(pd.Series([1]),dict(lotsize="75")).tolist(),[75])
        for lots in (-1,0.5,float("nan"),float("inf")):
            with self.assertRaises(ValueError):
                nfo_quantity(pd.Series([lots]),dict(lotsize=65))
        self.api.getCandleData.side_effect = lambda p: dict(status=True,data=[[p["todate"],84,87,83,85,0]])
        self.assertIsNone(self.select())

    def test_parallel_monitors_overnight_stops_after_squareoff(self):
        bot = live.LivePaperTrader("portfolio")
        bot.enable_parallel()
        late = self.t.replace(hour=15,minute=27)
        self.assertEqual(session(late),"afternoon")
        with patch.object(live,"get_ist_now",return_value=late):
            self.assertTrue(bot.is_market_open_now())
        self.assertFalse(any(entry_due(k,late) for k in ("p1","p2","p3","p4")))
        self.assertIsNone(session(late.replace(minute=30)))

    def test_swing_batch_is_shared_but_oi_rules_are_independent(self):
        self.feed.parallel_books=True
        self.feed.depth=Mock()
        self.feed.depth.signal_oi.return_value=None
        self.assertIsNotNone(self.select())
        self.assertEqual(self.feed.requests,13)
        for call in self.api.getCandleData.call_args_list:
            self.assertEqual(call.args[0]["fromdate"],"2026-12-14 14:58")
            self.assertEqual(call.args[0]["todate"],"2026-12-14 14:59")
        self.feed.book="B"
        self.assertIsNone(self.select())
        self.assertTrue(self.feed.scan["shared_grid"])
        self.assertEqual(self.feed.scan["oi_missing"],13)
        self.feed.depth.signal_oi.return_value=20000
        self.assertIsNotNone(self.select())
        self.assertEqual(self.feed.requests,13)
        self.t=self.t.replace(second=56)
        self.assertIsNone(self.select())
        self.assertIn("late",self.feed.scan["reason"])

    def test_swing_retries_throttles_within_original_budget(self):
        self.feed.parallel_books = True
        starts = []
        seen = set()
        def limited(params):
            starts.append(self.seconds)
            token = params["symboltoken"]
            if token not in seen and len(seen) < 11:
                seen.add(token)
                self.advance(.75)
                raise ValueError("429 rate limit")
            return self.read(params)
        self.api.getCandleData.side_effect = limited
        self.assertIsNotNone(self.select())
        self.assertEqual((self.feed.requests,self.feed.throttles),(24,11))
        self.assertNotIn("missing",self.feed.scan)
        self.assertTrue(all(b-a >= 1.149 for a,b in zip(starts,starts[1:])))
        self.assertLess(self.seconds,52)

    def test_last_strike_recovers_after_three_throttles(self):
        self.feed.parallel_books = True
        def limited(params):
            if params["symboltoken"] == "25850" and self.feed.throttles < 3:
                raise ValueError("429 rate limit")
            return self.read(params)
        self.api.getCandleData.side_effect = limited
        self.assertIsNotNone(self.select())
        self.assertEqual((self.feed.requests,self.feed.throttles),(16,3))
        self.assertEqual(self.feed.scan["received"],13)

    def test_incomplete_swing_is_never_ranked_or_retried_by_second_book(self):
        self.feed.parallel_books=True
        self.api.getCandleData.side_effect=lambda p: self.read(p) if p["symboltoken"]!="25850" else None
        self.assertIsNone(self.select())
        self.assertEqual(self.feed.scan["missing_strikes"],[25850])
        self.assertEqual(self.feed.scan["received"],12)
        before=self.feed.requests
        self.feed.book="B"
        self.assertIsNone(self.select())
        self.assertEqual(self.feed.requests,before)
        self.assertEqual(self.feed.scan["received"],12)

    def test_intraday_stale_strike_cannot_silently_drop_out(self):
        for rank, hour, target in [(1,13,None),(2,11,85.)]:
            with self.subTest(rank=rank):
                self.t = self.t.replace(hour=hour,minute=15,second=3)
                end = self.t.replace(second=0,microsecond=0)-timedelta(minutes=1)
                start = end.replace(hour=9,minute=15)
                def stale(params):
                    if params["symboltoken"] == "25850":
                        params = dict(params,todate=str(end-timedelta(minutes=1)))
                    return self.read(params)
                self.api.getCandleData.side_effect = stale
                self.feed.parallel_books = True
                rows = self.feed.chain(end.date(),[25800,25850],"CE",rank,start,end,
                                       target=target,floor=65,budget=6000)
                self.assertFalse(rows)
                self.assertEqual(self.feed.scan["missing_strikes"],[25850])
                self.assertEqual(self.feed.scan["received"],1)
                self.assertIn("incomplete",self.feed.scan["reason"])

    def test_parallel_intraday_grid_keeps_vwap_history_and_reuses_complete_rows(self):
        self.t = self.t.replace(hour=12,minute=15)
        end = self.t.replace(second=0)-timedelta(minutes=1)
        start = end.replace(hour=9,minute=15)
        self.feed.parallel_books = True
        def minute(params):
            self.assertEqual(params["fromdate"],"2026-12-14 09:15")
            response = self.read(params)
            response["data"].insert(0,[start.isoformat(),70.,72.,68.,70.,20])
            return response
        self.api.getCandleData.side_effect = minute
        for book in ("A","B"):
            self.feed.book = book
            rows = self.feed.chain(end.date(),[25800,25850],"CE",1,start,end,floor=80.,budget=9500.)
            self.assertEqual(list(rows[25800][0].index),[start,end])
            self.assertEqual(self.feed.scan["shared_grid"],book=="B")
        self.assertEqual(self.feed.requests,2)

    def test_all_strikes_and_reuse(self):
        self.assertIsNotNone(self.select())
        self.assertEqual(self.feed.requests,13)
        self.assertLess(self.seconds,10)
        self.assertIsNotNone(self.select())
        self.assertEqual(self.feed.hits,13)
        self.assertEqual(self.feed.requests,13)

    def test_deadline_incomplete_grid_and_throttle(self):
        self.api.getCandleData.side_effect=ValueError("exceeding access rate")
        self.assertIsNone(self.select())
        self.assertGreater(self.feed.throttles,1)
        self.assertLess(self.seconds,53)
        self.assertGreater(self.feed.scan["missing"],0)
        self.assertEqual(config.PAPER_MAX_ENTRY_SECONDS,60)

    def test_single_throttle_recovered_after_first_pass(self):
        def read(params):
            if self.feed.requests==1:
                raise ValueError("exceeding access rate")
            return self.read(params)
        self.api.getCandleData.side_effect=read
        self.assertIsNotNone(self.select())
        self.assertEqual(self.feed.requests,14)
        self.assertEqual(self.feed.throttles,1)

    def test_delayed_successful_spot_response_retried(self):
        self.api.getCandleData.side_effect=[
            dict(status=True,data=[["2026-12-14 14:58:00",1,1,1,1,0]]),
            dict(status=True,data=[["2026-12-14 14:59:00",2,2,2,2,0]])]
        result=self.feed.spot(dict(exchange="NSE",todate="2026-12-14 14:59"))
        self.assertEqual(result["data"][0][4],2)
        self.assertEqual(self.feed.requests,2)

    def test_warm_has_no_lookahead(self):
        self.t=self.t.replace(hour=14,minute=59)
        from src.data.paper_depth import MarketDepth
        depth=MarketDepth(self.api)
        self.feed.warm(self.t.date(),25856.,self.t,depth)
        self.assertEqual(self.feed.requests,6)
        self.assertTrue(all(x.args[0]["todate"].endswith("14:58") for x in self.api.getCandleData.call_args_list))
        self.assertGreater(len(depth.tokens),6)

    def test_partial_spot_is_replaced_and_open_minute_excluded(self):
        path = Path(self.temp)/"bars.csv"
        path.write_text("timestamp,open,high,low,close,volume\n2026-12-14 14:59:00,1,2,1,1,0\n")
        self.api.getCandleData.side_effect=None
        self.api.getCandleData.return_value=dict(status=True,data=[
            ["2026-12-14 14:59:00",1.,3.,1.,3.,0],["2026-12-14 15:00:00",1.,4.,1.,4.,0]])
        class Clock(datetime):
            @classmethod
            def now(cls,tz=None):
                return cls(2026,12,14,9,30,5,tzinfo=tz)
        with patch.object(checker.datetime,"datetime",Clock):
            df=checker.sync_and_update_candles(self.feed,str(path),refresh_overlap=True)
        self.assertEqual(df.close.tolist(),[3.])
        self.assertIn(pd.Timestamp("2026-12-14 14:59"),df.attrs["confirmed"])
        self.assertEqual(pd.read_csv(path).close.tolist(),[3.])

    def test_dispatch_and_boundaries(self):
        self.assertEqual(session(self.t),"afternoon")
        self.assertEqual(session(self.t.replace(hour=9)),"morning")
        self.assertIsNone(session(self.t.replace(hour=16)))
        self.assertIsNone(session(self.t.replace(day=13)))
        self.assertEqual([s for s in ("p1","p2","p3","p4") if entry_due(s,self.t)],["p2","p3"])
        self.assertTrue(entry_due("p4",self.t.replace(hour=10,minute=15)))
        self.assertFalse(entry_due("p4",self.t.replace(hour=10,minute=16)))
        self.assertTrue(entry_due("p1",self.t.replace(hour=14,minute=30)))

    def test_manual_monitor_and_verify_exclusion(self):
        with patch.dict(os.environ,NFOP_SESSION="afternoon",GITHUB_EVENT_NAME="workflow_dispatch"), \
             patch.object(health,"now_ist",return_value=self.t),patch("threading.Thread.start") as start:
            monitor=health.start_monitor(Mock())
            start.assert_called_once()
            self.assertIsNotNone(monitor)
        job=dict(event="workflow_dispatch",created_at="2026-12-14T04:07:12Z")
        with patch.object(health,"github",return_value=dict(workflow_runs=[
                job,dict(job,display_title="Verify paper runner")])):
            self.assertEqual(health.day_runs(),[job])

    def test_stale_spot_warns_once_and_never_enters(self):
        bot=live.LivePaperTrader("portfolio")
        bot.broker=Mock()
        bot.feed=self.feed
        bot.health_monitor=Mock()
        frame=pd.DataFrame({"timestamp":[self.t-timedelta(minutes=1)]})
        with patch.object(live,"get_ist_now",return_value=self.t),patch.object(live,"audit_scan") as log, \
             patch.object(bot,"process_live_portfolio_pillar") as evaluate:
            for _ in range(2):
                bot._scan_pillar("p3",frame,self.t.date(),self.t,25850.)
            log.assert_called_once()
            evaluate.assert_not_called()
            bot.health_monitor.warn.assert_called_once()

    def test_closed_market_diagnostics_end_to_end(self):
        from src.verify_scan import verify_scan
        folder = Path(self.temp)
        (folder/"data").mkdir()
        index = pd.date_range("2026-12-14 09:15",periods=345,freq="min")
        frame = pd.DataFrame(dict(timestamp=index,open=25000.,high=25060.,
                                  low=24940.,close=25000.,volume=0))
        frame.to_csv(folder/"data/nifty_1min_real.csv",index=False)
        def read(params):
            if params["exchange"] == "NSE":
                return {"status":True,"data":frame.values.tolist()}
            return self.read(params)
        self.api.getCandleData.side_effect=read
        from contextlib import chdir
        with chdir(folder), patch("src.verify_scan.ist_now",return_value=self.t.replace(hour=18)), \
                patch("src.verify_scan.CandleFeed",return_value=self.feed):
            verify_scan(self.api)
        self.assertEqual(self.feed.requests,14)
        self.api.placeOrder.assert_not_called()
