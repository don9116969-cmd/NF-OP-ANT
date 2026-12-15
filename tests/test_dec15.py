from datetime import datetime, timedelta
import os
import struct
import tempfile
import unittest
from unittest.mock import Mock, patch, call

from src import paper_clock as clock
from src.data.paper_depth import MarketDepth, IST
import test_session_feed as sessions


class ClockTests(unittest.TestCase):
    def setUp(self):
        self.t = datetime(2026,12,16,8,50,tzinfo=clock.IST)
        self.dispatch = self.enterContext(patch.object(clock,"dispatch"))
        self.now = self.enterContext(patch.object(clock,"now",return_value=self.t))
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ,GITHUB_OUTPUT=os.path.join(tmp,"output")))

    def test_next_and_morning(self):
        clock.run("start",self.t.date(),"first")
        self.assertEqual(self.dispatch.call_args_list,[
            call("paper_clock.yml",mode="next",day="2026-12-17"),
            call("trading_bot.yml",verify_only="false")])

    def test_weekend_only_renews(self):
        self.now.return_value = self.t+timedelta(days=3)
        clock.run("start",self.now.return_value.date(),"next")
        self.dispatch.assert_called_once_with("paper_clock.yml",mode="next",day="2026-12-20")

    def test_stale_and_early(self):
        for days in (-1,1):
            with self.assertRaises(RuntimeError):
                clock.run("start",self.t.date()+timedelta(days=days),"next")
        self.dispatch.assert_not_called()

    def test_verify_is_read_only(self):
        clock.run("start",self.t.date(),"verify")
        self.dispatch.assert_called_once_with("paper_health.yml",send_confirmation="false")

    def test_trade_boundary(self):
        depth = MarketDepth(Mock())
        for stamp,price in [(self.t-timedelta(seconds=1),8000),(self.t,9800)]:
            packet = bytearray(379)
            for offset,value in [(43,price),(67,650),(123,int(stamp.timestamp()))]:
                struct.pack_into("<q",packet,offset,value)
            depth.observe_trade(packet,Mock(timestamp=stamp.replace(tzinfo=None),token="65"))
        boundary = self.t.astimezone(IST).replace(tzinfo=None)
        self.assertEqual(depth.boundary_price("65",boundary-timedelta(minutes=1)),80)
        self.assertIsNone(depth.boundary_price("65",boundary))


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.s = sessions.SessionTests()
        self.addCleanup(self.s.doCleanups)
        self.s.setUp()

    def test_repeated_spot_throttle(self):
        self.s.api.getCandleData.side_effect = [ValueError("429")]*4+[
            dict(status=True,data=[["2026-12-14 14:59:00",2,2,2,2,0]])]
        self.assertTrue(self.s.feed.spot(dict(exchange="NSE",todate="2026-12-14 14:59")))
        self.assertEqual(self.s.feed.throttles,4)

    def test_screen_and_verify(self):
        self.s.feed.depth = Mock()
        self.s.feed.depth.boundary_price.side_effect = lambda token,end: 80 if token=="25850" else 120
        self.assertIsNotNone(self.s.select())
        self.assertEqual(self.s.feed.scan["screened"],12)
        self.assertEqual(self.s.feed.requests,1)

    def test_mismatch_requires_all_strikes(self):
        self.s.feed.depth = Mock()
        self.s.feed.depth.boundary_price.return_value = 78
        self.assertIsNotNone(self.s.select())
        self.assertTrue(self.s.feed.scan["stream_mismatch"])
        self.assertEqual(self.s.feed.requests,13)
