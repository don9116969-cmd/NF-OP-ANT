import threading
import unittest
from datetime import datetime, timedelta
from unittest.mock import Mock, patch
from types import SimpleNamespace
from src.data.upstox_primary import UpstoxReader
from src.growth.tape import Tape
from src import reconcile


class OpeningRecovery(unittest.TestCase):
    def setUp(self):
        self.minute = datetime(2026,12,30,13,20)
        self.reader = r = UpstoxReader.__new__(UpstoxReader)
        r.now = lambda: self.minute + timedelta(seconds=9)
        r.depth = Mock(priority={"54749"})
        r.depth.upstox = r
        r.reserve = None
        r.open_retry = {}
        r.opens = {}
        r.exchange_minutes={}
        r.lock=threading.Lock()
        r.feed = Mock(invalid=False,next_read=0,mapping={"54749":("NSE_FO|54749",65)})
        self.row = ["2026-12-30T13:20:00+05:30",100.,120.,95.,115.,65,12345]
        self.rows = [self.row]
        r.feed.get.return_value = {"candles": self.rows}

    def test_only_open_published(self):
        stream = Mock(generation=1,snap_units=True)
        stream.current_bar.return_value = None
        tape = Tape(SimpleNamespace(depth=self.reader.depth,minutes=stream),Mock())
        tape.read = Mock(return_value={self.minute-timedelta(minutes=i):(101,102,99,100,1)
                                      for i in range(1,6)})
        with patch("src.growth.tape.ist_now",self.reader.now):
            bars = tape.f1(dict(exchange="NFO",symboltoken="54749",fromdate="2026-12-30 13:15",
                                todate="2026-12-30 13:20"))["data"]
        self.assertEqual(bars[-1][1:],[100.,None,None,None,None])
        self.assertIsNone(self.reader.recover_f1_open("54749",self.minute))
        self.reader.feed.get.assert_called_once()

    def test_refuse_stale_duplicate_empty_and_fractional_lots(self):
        for rows in ([], [self.row,self.row], [self.row[:5]+[0]], [self.row[:5]+[1]],
                     [["2026-12-30T13:19:00+05:30",*self.row[1:]]]):
            self.reader.open_retry.clear()
            self.reader.feed.get.return_value={"candles":rows}
            self.assertIsNone(self.reader.recover_f1_open("54749",self.minute))

    def test_f1_exchange_interval_and_open_without_history(self):
        stream=Mock(generation=1,snap_units=True)
        stream.current_bar.return_value=None
        tape=Tape(SimpleNamespace(depth=self.reader.depth,minutes=stream),Mock())
        tape.f1_token="54749"
        tape.read=Mock(side_effect=AssertionError("unexpected history call"))
        self.reader.opens={k:(self.minute,100) for k in ("54749","99926000")}
        interval={self.minute-timedelta(minutes=i):(101,102,99,100,1) for i in range(1,6)}
        self.reader.exchange_minutes={"54749":interval}
        self.assertFalse(tape.f1_ready(self.minute))
        self.reader.exchange_minutes["99926000"]=interval
        self.assertTrue(tape.f1_ready(self.minute))
        with patch("src.growth.tape.ist_now",self.reader.now):
            data=tape.f1(dict(exchange="NFO",symboltoken="54749",fromdate="2026-12-30 13:15",
                              todate="2026-12-30 13:20"))["data"]
        self.assertEqual(len(data),6)
        self.assertEqual(data[-1][1:],[100,None,None,None,None])
        self.reader.feed.get.assert_not_called()

    def test_index_exchange_open_only_with_zero_volume(self):
        self.reader.feed.mapping["99926000"]=("NSE_INDEX|Nifty 50",1)
        self.row[5]=0
        self.assertEqual(self.reader.recover_f1_open("99926000",self.minute),100.)

    def test_short_lag_does_not_send_telegram(self):
        from src.growth.hybrid import Futures
        f=Futures.__new__(Futures)
        f.trader=SimpleNamespace()
        f.store,f.send=Mock(),Mock()
        f.boundary=self.minute
        f.lagging=False
        f.delay_since=None
        with patch("src.growth.hybrid.ist_now",return_value=self.minute+timedelta(seconds=35)):
            for cursor in (self.minute-timedelta(minutes=5),self.minute):
                f.job=Mock()
                f.job.result.return_value={"cursor":cursor.isoformat()}
                f.collect({})
        f.send.assert_not_called()

    def test_expired_open_leg_cannot_use_flat_replay(self):
        old=dict(active_symbol="OLD",active_token="1",expiry_date="2026-12-29",
                 last_1m_bar="2026-12-29T15:25:00")
        current=dict(active_symbol="NEW",active_token="2",expiry_date="2027-01-25")
        lines=[]
        with patch.object(reconcile,"read",side_effect=[current,{}, {},old,{"f1":{"symbol":"OLD"}},
                                                        {"f1":{"position":{"symbol":"OLD"}}}]), \
             patch.object(reconcile,"journal",return_value=[]),patch.object(reconcile,"step_hybrid_f1") as step:
            reconcile.f1(Mock(day="2026-12-30"),"old",lines,True)
            step.assert_not_called()
            self.assertIn("incomplete",lines[-1])

    def test_delay_notifications_distinguish_separate_outages(self):
        from src.growth.hybrid import Futures
        f=Futures.__new__(Futures)
        f.trader=SimpleNamespace()
        f.store=Mock()
        f.send=Mock()
        with patch("src.growth.hybrid.ist_now",return_value=self.minute+timedelta(minutes=10)):
            for minute in (20,25):
                f.boundary=self.minute.replace(minute=minute)
                f.lagging=False
                f.delay_since=None
                for _ in range(2):
                    f.job=Mock()
                    f.job.result.side_effect=ConnectionError("stale cursor")
                    f.collect({})
        self.assertEqual(f.send.call_count,2)
        self.assertNotEqual(*f.send.call_args_list)

    def test_angel_decode_retry_outside_live_scans_only(self):
        from src.data.angel_reserve import AngelReserve
        from SmartApi.smartExceptions import DataException
        r=AngelReserve(SimpleNamespace(now=lambda:self.minute.replace(hour=16)))
        r.ready.set()
        params=dict(interval="ONE_MINUTE",exchange="NSE",symboltoken="99926000",
                    fromdate="2026-12-30 09:15",todate="2026-12-30 15:29")
        r._read=Mock(side_effect=[DataException("opaque"),dict(status=True,data=[])])
        with patch("src.data.angel_reserve.timer.sleep"):
            self.assertEqual(r.candles(params)["data"],[])
            self.assertEqual(r._read.call_count,2)
            r.owner.now=lambda:self.minute
            r._read=Mock(side_effect=DataException("opaque"))
            with self.assertRaisesRegex(ConnectionError,"transport"):
                r.candles(params)
            r._read.assert_called_once()

    def test_off_hours_rejections_are_bounded_and_fail_closed(self):
        from src.data.angel_reserve import AngelReserve
        r=AngelReserve(SimpleNamespace(now=lambda:self.minute.replace(hour=16)))
        r.ready.set()
        r._read=Mock(return_value=dict(status=False,errorcode="AB1004"))
        with patch("src.data.angel_reserve.timer.sleep"), self.assertRaises(ConnectionError):
            r.candles(dict(interval="ONE_MINUTE",exchange="NSE",symboltoken="99926000",
                           fromdate="2026-12-30 09:15",todate="2026-12-30 15:29"))
        self.assertEqual(r._read.call_count,3)

    def test_live_throttle_blocks_following_requests_without_sleeping(self):
        from src.data.angel_reserve import AngelReserve
        r=AngelReserve(SimpleNamespace(now=lambda:self.minute))
        r.ready.set()
        r._read=Mock(return_value=dict(status=False,errorcode="AB1021"))
        with patch("src.data.angel_reserve.timer.sleep") as wait:
            for token in ("99926000","99926009"):
                with self.assertRaises(ConnectionError):
                    r.candles(dict(interval="ONE_MINUTE",exchange="NSE",symboltoken=token))
            r._read.assert_called_once()
            wait.assert_called_once()
