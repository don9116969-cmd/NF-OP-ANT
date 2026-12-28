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
