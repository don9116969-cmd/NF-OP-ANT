import os
import unittest
from unittest.mock import Mock, patch
from datetime import datetime, timedelta
from src.data.upstox_primary import UpstoxReader
from src.data.session_archive import prior_index
from src.data import real_option_feed


class ProviderOutage(unittest.TestCase):
    def setUp(self):
        self.reader = UpstoxReader.__new__(UpstoxReader)
        self.reader.reserve = Mock(active=False)
        self.reader.reserve.ready.is_set.return_value=True
        self.reader._rows = Mock(return_value=[])
        self.reader.now = lambda: datetime(2026,12,30,8)
        self.request = dict(exchange="NFO",symboltoken="123",interval="ONE_MINUTE",
                            fromdate="2026-12-29 09:15",todate="2026-12-29 15:29")

    def test_active_bypasses_primary(self):
        self.reader.reserve.active=True
        self.reader.getCandleData(self.request)
        self.reader.getOIData(self.request)
        self.assertEqual(self.reader.reserve.candles.call_count,2)
        self.reader._rows.assert_not_called()

    def test_empty_oi_routes_to_standby(self):
        self.reader.getOIData(self.request)
        self.reader.reserve.candles.assert_called_once_with(self.request,oi=True)

    def test_archive_forbids_wrong_instrument_and_today(self):
        day=self.reader.now().date()
        self.assertEqual(prior_index("99926000",day,day),[])
        self.assertEqual(prior_index("123",day-timedelta(days=1),day),[])

    def test_empty_both_uses_only_exact_requested_range(self):
        self.reader.reserve.candles.return_value={"data":[]}
        req=dict(self.request,exchange="NSE",symboltoken="99926000",todate="2026-12-29 09:15")
        with patch("src.data.session_archive.prior_index",return_value=[
                ["2026-12-29T09:15:00+05:30"],["2026-12-29T09:16:00+05:30"]]):
            self.assertEqual(len(self.reader.getCandleData(req)["data"]),1)
            self.assertFalse(self.reader.getCandleData(self.request)["data"])

    def test_directory_fallback_bounded(self):
        with patch.dict(os.environ,NFOP_DATA_PROVIDER="UPSTOX",NFOP_ANGEL_BACKUP="1"), \
                patch.object(real_option_feed,"SCRIP_MASTER_PATH","no-such-file"), \
                patch("src.data.upstox_backup.download_directory",side_effect=OSError) as primary, \
                patch("urllib.request.urlopen",side_effect=OSError) as alternate, patch("time.sleep"):
            with self.assertRaises(RuntimeError):
                real_option_feed._read_or_download(16)
            primary.assert_called_once()
            self.assertEqual(alternate.call_count,4)

    def test_confirmed_stream_stall_switches_without_second_timeout(self):
        import threading
        r=self.reader
        r.depth=Mock(stop=Mock(),condition=threading.Condition(),transfer={},priority=set(),tokens=set())
        r.depth.stop.is_set.return_value=False
        r.depth.stop.wait.return_value=False
        r.feed=Mock(invalid=False,mapping={})
        r.feed.socket.return_value.recv.return_value=None
        r.stalled=Mock(return_value=True)
        r.stamps,r.opens,r.prices,r.subscribed={},{},{},set()
        r.lock=threading.Lock()
        r.volume_sample={}
        r.exchange_minutes={"expired":{}}
        r.reconnects=0
        r._run()
        r.feed.socket.assert_called_once()
        r.depth.disconnect.assert_called_once_with(0)
        self.assertFalse(r.exchange_minutes)
        r.reserve.take_over.assert_called_once()

    def test_start_without_primary_credentials_requires_explicit_backup(self):
        with patch.dict(os.environ,UPSTOX_ANALYTICS_TOKEN="",NFOP_ANGEL_BACKUP="1"), \
                patch("src.data.upstox_primary.held_contracts",return_value=[]):
            self.assertTrue(UpstoxReader(Mock()).feed.invalid)
            os.environ["NFOP_ANGEL_BACKUP"]="0"
            with self.assertRaises(RuntimeError):
                UpstoxReader(Mock())
