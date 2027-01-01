import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock
from types import SimpleNamespace as NS
from unittest.mock import patch

import pandas as pd
from src import signal_recovery as r


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.at = datetime(2026,12,30,10,30)
        self.state = {"audit": {}, "f1_observed": {}}

    def test_all_boundaries(self):
        keys = list(r.schedule(self.at.date()))
        self.assertEqual(len(set(keys)),114)
        self.assertEqual({s for _,s in keys}, {"p1","p2","p3","p4","NIFTY","E4","BN1","Buffer","F1"})
        self.assertIn((self.at,"NIFTY"),keys)
        self.assertIn((self.at,"F1"),keys)

    def test_cutoff_and_clean(self):
        def due(seconds):
            return list(r.pending(self.at+timedelta(seconds=seconds),self.at,[],self.state))
        self.assertFalse(due(59.999))
        self.assertEqual(len(due(60)),2)
        self.state["audit"]["2026-12-30 10:29"]="no qualified setup"
        self.state["f1_observed"][self.at.isoformat()]="2026-12-30T10:30:59"
        self.assertFalse(due(61))
        self.state["f1_observed"][self.at.isoformat()]="2026-12-30T10:31:00"
        self.assertEqual(due(61),[(self.at,"F1")])

    def test_pillar_warning(self):
        at = self.at.replace(minute=5)
        row = dict(book="E",time=at.isoformat(),slot="p4",warning=True)
        def due():
            return list(r.pending(at+r.MIN,at,[row],self.state))
        self.assertIn((at,"p4"),due())
        row["warning"]=False
        self.assertNotIn((at,"p4"),due())

    def test_retry_restart_no_execution(self):
        with tempfile.TemporaryDirectory() as d, patch.object(r,"recover",side_effect=[ValueError(), "PE"]) as scan:
            path = Path(d)/"log"
            self.state["f1_observed"][self.at.isoformat()] = self.at.isoformat()
            owner = NS(state=self.state)
            for s in (60,62,71,99):
                r.Recovery(self.at,path).tick(owner,self.at+timedelta(seconds=s))
            self.assertEqual(scan.call_count,2)
            self.assertEqual(scan.call_args.args,(owner,self.at,"NIFTY"))
            rows = list(r.read_rows(path))
            self.assertEqual([x["status"] for x in rows],["unverified","signal"])
            self.assertEqual(rows[-1]["execution"],"expired")
            self.assertEqual(owner.state["audit"],{})

    def test_time_fence_and_missing_minute(self):
        prior = pd.DataFrame({"timestamp":[pd.Timestamp("2026-12-29 15:29")]})
        start = self.at.replace(hour=9,minute=15)
        bars = {start+i*r.MIN:(1,2,1,2,0,None) for i in range(80)}
        feed = NS(prior=prior,history_error=None,stream=lambda:NS(lock=Lock(),closed={r.SPOT:bars}))
        frame = r.spot_frame(feed,self.at)
        self.assertEqual(frame.timestamp.max(),self.at-r.MIN)
        del bars[start]
        with self.assertRaises(KeyError):
            r.spot_frame(feed,self.at)

    def test_growth_no_download(self):
        start = self.at.replace(hour=9,minute=15)-timedelta(days=25)
        source = NS(chains={True:{1:2}},prefix={(r.SPOT,start):{self.at:(),self.at-r.MIN:()}},tape=None)
        replay = r.Growth(source,self.at,True)
        self.assertEqual(list(replay.candles(r.SPOT,start,self.at-r.MIN,"NSE")),[self.at-r.MIN])
        with self.assertRaises(ValueError):
            replay.candles(r.SPOT,start,self.at,"NSE")

    def test_swing_grid_ignores_future_and_missing_oi_is_unknown(self):
        from unittest.mock import patch
        at = self.at.replace(hour=15,minute=0)
        end = at-r.MIN
        stream = NS(lock=Lock(),closed={"1":{end:(80,81,79,80,65,10000),at:(90,91,89,90,65,1)}},totals={})
        grid = r.Grid(stream,at,"p3")
        with patch.dict(r.contracts._EXP_MAP_CACHE, NIFTY=[("x",at.date())]), patch.dict(
                r.contracts._LOOKUP_CACHE,NIFTY={("x","PE",25000):dict(lotsize=65,token="1",symbol="A")}):
            args = (at.date(),[25000],"PE",1,end-r.MIN,end)
            self.assertEqual(list(grid.chain(*args)[25000][0].index),[end])
            stream.closed["1"][end]=(80,81,79,80,65,None)
            with self.assertRaises(ValueError):
                grid.chain(*args)

    def test_f1_completed_cross_only(self):
        at = self.at
        times = pd.date_range(end=at-r.MIN,periods=60,freq="min")
        frame = pd.DataFrame(dict(timestamp=times,high=1,low=1,close=1))
        owner = NS(trader=NS(feed=None))
        with patch.object(r,"spot_frame",return_value=frame), patch.object(
                r,"compute_futures_15m_indicators",return_value=pd.DataFrame(
                dict(timestamp=[at-15*r.MIN],signal=[-1]))) as compute:
            self.assertEqual(r.recover(owner,at,"F1"),"SHORT")
            self.assertEqual(compute.call_args.args[0].timestamp.max(),at-15*r.MIN)

    def test_audit_does_not_inflate_clean_counts(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"log"
            rows=[dict(at=self.at.isoformat(),slot="p1",status=status,signal="CE")
                  for status in ("unverified","signal")]
            path.write_text("\n".join(map(json.dumps,rows)))
            text=r.report(self.at.date(),path)
            self.assertIn("signals 1",text)
            self.assertIn("unknown 0",text)
            self.assertIn("no late orders",text)

    def test_transfer_distinguishes_old_miss_from_current_failure(self):
        from src.nine import Nine
        from src.paper_handoff import scanner_ack
        now = self.at.replace(hour=13,minute=3)
        receipt = dict(previous="1-1",owner="2-1",since="2026-12-30T13:02:25")
        owner = NS(trader=NS(receipt=receipt),state=self.state,thread=NS(is_alive=lambda:True),
                   store=NS(failed=False),futures=NS(lagging=False))
        self.state["f1"] = {"cursor":"2026-12-30T13:00:00"}
        with patch("src.nine.paused",return_value=False):
            counts,flags = Nine.coverage(owner,now)
            self.assertEqual(flags,["inherited growth scans"])
            row = dict(context="paper/scanner/2-1",state="failure",
                       description=f"{now.isoformat()} 0/0/0/0{counts} {flags[0]}")
            self.assertTrue(scanner_ack([row],receipt,now))
            for failure in ("F1 stale","Telegram polling stale","handover unverified","quotes unconfirmed"):
                self.assertFalse(scanner_ack([dict(row,description=row["description"]+", "+failure)],receipt,now))
            self.assertIn("growth scans",Nine.coverage(owner,now+timedelta(minutes=30))[1])

    def test_expired_read_does_not_expose_next_candle_or_change_live_cache(self):
        from src.data.upstox_primary import UpstoxReader
        from unittest.mock import Mock
        reader = UpstoxReader.__new__(UpstoxReader)
        reader.now = lambda: self.at + r.MIN
        reader.reserve = None
        reader.cache = {}
        minute = self.at-r.MIN
        bars = [[t.isoformat()+"+05:30",80,81,79,80,130,11000] for t in (self.at,minute)]
        get = Mock(return_value={"candles":bars})
        reader.feed = NS(get=get,invalid=False,next_read=0,mapping={"48027":("NSE_FO|48027",65)})
        result = reader.expired_option_history("48027",minute,minute)
        self.assertEqual(result,{minute:(80,81,79,80,2)})
        self.assertFalse(reader.cache)
        reader.now = lambda: self.at + r.MIN-timedelta(microseconds=1)
        with self.assertRaises(ValueError):
            reader.expired_option_history("48027",minute,minute)
        get.assert_called_once()

    def test_late_retry_yields_to_live_work_and_deduplicates(self):
        from unittest.mock import Mock
        from threading import Event
        minute=self.at-r.MIN
        get=Mock(return_value={minute:(80,81,79,80,2)})
        owner=NS(primary=NS(expired_option_history=get),stop=Event(),transferring=lambda:False,
                 futures=NS(lagging=False,job=None),engine=NS(jobs={"entry":1},offers={}))
        repair=r.HistoryRepair(owner,lambda:self.at+r.MIN+timedelta(seconds=8))
        with self.assertRaises(ValueError):
            repair.fetch("1",minute,minute)
        get.assert_not_called()
        owner.engine.jobs.clear()
        source=NS(tape=None,chains={True:{}})
        replay=r.Growth(source,self.at,True)
        replay.repair=repair
        for _ in range(2):
            self.assertEqual(replay.candles("1",minute,minute)[minute][3],80)
        with self.assertRaises(ValueError):
            replay.candles("2",minute,minute)
        get.assert_called_once_with("1",minute,minute)

    def test_closing_retry_exact_missing_signal_and_conflict(self):
        from src.reconcile import ReplayFeed
        from unittest.mock import Mock
        start,end=self.at-2*r.MIN,self.at-r.MIN
        a=(80,81,79,80,2)
        frame=pd.DataFrame([a,a],index=[start,self.at])
        feed=ReplayFeed(NS(read=None,candles=lambda _:frame,until=123),None)
        feed._angel=Mock(return_value={start:a,end:a})
        self.assertEqual(feed.candles("1",start,end),{start:a,end:a})
        feed._angel.assert_called_once_with("1",start,end,"NFO",123)
        feed._angel.return_value={start:(81,81,79,80,2),end:a}
        with self.assertRaisesRegex(ValueError,"conflicting"):
            feed.candles("1",start,end)
        feed._angel.return_value={start:a}
        with self.assertRaisesRegex(ValueError,"missing original"):
            feed.candles("1",start,end)

    def test_backup_probe_backoff_is_bounded_and_live_does_not_wait(self):
        from src.data.angel_reserve import AngelReserve
        from unittest.mock import Mock
        reserve=AngelReserve(NS(now=lambda:self.at.replace(hour=16)))
        reserve.ready.set()
        reserve._read=Mock(return_value=dict(status=False,message="HTTP 429"))
        params=dict(interval="ONE_MINUTE",exchange="NSE",symboltoken="99926009")
        elapsed=[1000.]
        def advance(seconds):
            elapsed[0]+=seconds
        with patch.dict("os.environ",NFOP_RESERVE_PROBE="1"),patch(
                "src.data.angel_reserve.timer.monotonic",side_effect=lambda:elapsed[0]),patch(
                "src.data.angel_reserve.timer.sleep",side_effect=advance):
            with self.assertRaises(ConnectionError):
                reserve.candles(params)
            self.assertEqual(reserve.throttles,4)
            self.assertGreaterEqual(elapsed[0],1370)
            reserve.owner.now=lambda:self.at
            with self.assertRaisesRegex(ConnectionError,"cooldown"):
                reserve.candles(params)
            self.assertEqual(reserve._read.call_count,4)

    def test_growth_reuses_original_strikes_without_consuming_retries(self):
        end=self.at-r.MIN
        cache={("NFO","1",end,end):{end:(80,81,79,80,2)}}
        replay=r.Growth(NS(tape=None,chains={True:{}},cache=cache),self.at,True)
        replay.repair=NS(fetch=lambda *args:self.fail("unnecessary history request"))
        self.assertEqual(replay.candles("1",end,end)[end][3],80)
