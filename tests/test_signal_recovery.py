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
