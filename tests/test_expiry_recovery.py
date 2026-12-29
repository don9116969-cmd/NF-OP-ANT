import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch

from src.data.angel_reserve import AngelReserve
from src.growth.tape import Tape


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026,12,28,9,20)
        self.reader = SimpleNamespace(opens={"58875":(self.now,25358.)})
        owner = SimpleNamespace(upstox=self.reader,connected=Mock())
        stream = Mock(generation=1,snap_units=True)
        stream.current_bar.return_value=None
        self.tape=Tape(SimpleNamespace(depth=owner,minutes=stream),Mock())
        self.params=dict(exchange="NFO",symboltoken="58875",interval="ONE_MINUTE",
                         fromdate="2026-12-28 09:15",todate="2026-12-28 09:20")

    def test_open_without_calibrated_volume(self):
        rows={self.now-timedelta(minutes=i):(25358.,25358.,25358.,25358.,1) for i in range(1,6)}
        self.tape.read=Mock(return_value=rows)
        with patch("src.growth.tape.ist_now",return_value=self.now):
            result=self.tape.f1(self.params)
        self.assertEqual(self.tape.read.call_args.args[2],self.now-timedelta(minutes=1))
        self.assertEqual(result["data"][-1][1:],[25358.,None,None,None,None])

    def test_retry_does_not_wait_for_unrelated_open(self):
        self.reader.opens.clear()
        # One minute late. Only the sealed 09:20 decision is relevant.
        self.tape.read=Mock(return_value={
            self.now-timedelta(minutes=i):(25358.,25358.,25358.,25358.,1) for i in range(6)})
        with patch("src.growth.tape.ist_now",return_value=self.now+timedelta(minutes=1)):
            result=self.tape.f1(dict(self.params,todate="2026-12-28 09:21"))
        self.assertEqual(self.tape.read.call_args.args[2],self.now)
        self.assertEqual(len(result["data"]),6)

    def test_refuse_stale_open(self):
        self.reader.opens.clear()
        with patch("src.growth.tape.ist_now",return_value=self.now):
            with self.assertRaises(ConnectionError):
                self.tape.f1(self.params)

    def test_standby_rejects_invalid_and_forming(self):
        r=AngelReserve(SimpleNamespace(now=lambda:self.now))
        with self.assertRaises(ConnectionError):
            r.candles(self.params)
        r.ready.set()
        rows=[["2026-12-28T09:20:00+05:30",1,2,1,2,1]]
        r._read=Mock(return_value=dict(status=True,data=rows))
        with patch("src.data.angel_reserve.timer.sleep"):
            self.assertEqual(r.candles(self.params)["data"],[])
            rows.append(["2026-12-28T09:19:00+05:30",1,2,3,4,1])
            with self.assertRaises(ValueError):
                r.candles(self.params)


class ArchiveTests(unittest.TestCase):
    def test_complete_only_and_no_journal_changes(self):
        from src import reconcile as audit
        from tempfile import TemporaryDirectory
        from pathlib import Path
        import pandas as pd
        import json
        with TemporaryDirectory() as tmp, patch.object(audit,"DATA",Path(tmp)):
            data=Path(tmp)
            (data/"futures_state.json").write_text(json.dumps(dict(expiry_date="2026-12-29",active_token="58875")))
            names=["nifty_1min_real.csv","banknifty_1min_real.csv","hybrid_spot.csv","nifty_fut_1min_real.csv"]
            header="timestamp,open,high,low,close,volume\n"
            for name in names:
                (data/name).write_text(header)
            df=pd.DataFrame(dict(open=10.,high=11.,low=9.,close=10.,volume=1.),
                index=pd.date_range("2026-12-29 09:15",periods=375,freq="min",name="timestamp"))
            feed=Mock(day="2026-12-29")
            feed.complete_session.side_effect=[df,df.iloc[:-1],df,df]
            notes=[]
            self.assertEqual(len(audit.close_archives(feed,notes)),3)
            self.assertEqual((data/names[1]).read_text(),header)
            self.assertEqual(len((data/names[3]).read_text().splitlines()),376)
            self.assertTrue(any("incomplete" in x for x in notes))

    def test_compact_report_retains_missed_trade(self):
        from src.reconcile import concise_report
        msg=concise_report("Audit\n13:15 P1 · No flip | live ⚠️ flagged\n15:00 P3 · ⚠️ Possible missed entry · PE")
        self.assertIn("15:00 P3",msg)
        self.assertNotIn("No flip",msg)
