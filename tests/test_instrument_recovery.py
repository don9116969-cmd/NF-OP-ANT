import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock

from src.data import real_option_feed as feed


class InstrumentRecovery(unittest.TestCase):
    def test_mirror_then_validated_cache(self):
        rows = [dict(name=name, instrumenttype=kind, expiry=expiry, token=str(i+10),
                     symbol=name+"TESTCE" if kind=="OPTIDX" else name+"TESTFUT",
                     lotsize="65", strike="2500000", exch_seg="NFO")
                for i,(name,kind,expiry) in enumerate([
                    ("NIFTY","OPTIDX","01JAN2099"),("NIFTY","OPTIDX","08JAN2099"),
                    ("BANKNIFTY","OPTIDX","08JAN2099"),("NIFTY","FUTIDX","08JAN2099")])]
        response=MagicMock()
        response.__enter__.return_value.read.return_value=json.dumps(rows).encode()
        with tempfile.TemporaryDirectory() as tmp, patch.object(feed,"SCRIP_MASTER_PATH",str(Path(tmp)/"cache")), \
                patch.object(feed.urllib.request,"urlopen",side_effect=[OSError("403"),response]) as get:
            self.assertEqual(feed._read_or_download(16), rows)
            self.assertEqual(feed._read_or_download(16), rows)
            self.assertEqual(get.call_count,2)
            self.assertNotEqual(get.call_args_list[0].args[0].host,get.call_args_list[1].args[0].host)
            os.utime(feed.SCRIP_MASTER_PATH,(1,1))
            with patch("time.sleep"),patch.object(feed.urllib.request,"urlopen",side_effect=OSError), \
                    patch("src.data.upstox_backup.download_directory",side_effect=OSError):
                with self.assertRaises(RuntimeError):
                    feed._read_or_download(16)
            with self.assertRaises(ValueError):
                feed.validate_master(rows[:-1])

    def test_nse_directory_identity_and_duplicates(self):
        from datetime import date
        from src.data.upstox_backup import exchange_directory
        row = dict(segment="NSE_FO", exchange="NSE", underlying_type="INDEX", underlying_symbol="NIFTY",
                   instrument_type="PE", expiry=1799173799000, exchange_token="43990", lot_size=65,
                   instrument_key="NSE_FO|43990", strike_price=25000)
        day = date(2026,12,28)
        result = exchange_directory([row], day)[0]
        self.assertEqual(result["symbol"],"NIFTY05JAN2725000PE")
        self.assertEqual(result["strike"],"2500000")
        self.assertEqual(exchange_directory([row],date(2027,1,6)),[])
        for invalid in ([row,row],[dict(row,instrument_key="NSE_FO|1")]):
            with self.assertRaises(ValueError):
                exchange_directory(invalid,day)

    def test_blocked_background_download_and_recovery(self):
        stop=MagicMock()
        stop.is_set.return_value=False
        alerts=[]
        waiting=threading.Event()
        resume=threading.Event()
        def pause(seconds):
            waiting.set()
            resume.wait(2)
        stop.wait.side_effect=pause
        with patch.object(feed,"_MANAGED",False),patch.object(feed,"_READY",threading.Event()), \
                patch.object(feed,"_load_master",side_effect=[OSError(),OSError(),[]]):
            thread=feed.start_discovery(stop,alerts.append)
            self.assertTrue(waiting.wait(2))
            with self.assertRaises(feed.DiscoveryPending):
                feed.ensure_scrip_master()
            resume.set()
            thread.join(3)
            self.assertFalse(thread.is_alive())
            self.assertTrue(feed._READY.is_set())
            self.assertEqual(len(alerts),2)
