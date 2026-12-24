"""Read-only feed tests using the recorded NSE session and offline protocol fixtures."""
import csv
import os
from datetime import datetime, timedelta
from pathlib import Path
from time import monotonic
import unittest
from unittest.mock import Mock, patch

from src.data.paper_depth import MarketDepth
from src.data.upstox_backup import Backup, contracts, configured, parse, IST, MIN, verify
from src.data.upstox_wire import Response
from src.growth.feed import Feed
from src.data.history_gate import HistoryThrottle


class BackupTests(unittest.TestCase):
    def setUp(self):
        self.t = datetime(2026,12,21,10,30)
        self.depth = MarketDepth(Mock(),live=True)
        self.b = Backup("not-a-credential",self.depth,Mock(),lambda:self.t)
        self.b.mapping = {"58875":("NSE_FO|58875",65)}
        with Path(__file__).with_name("stream_recorded.csv").open() as f:
            self.rows = [[datetime.fromisoformat(ts).replace(tzinfo=IST).isoformat(),
                          *map(float,ohlc),int(v)*65,0] for name,ts,*ohlc,v in csv.reader(f)
                         if name=="nifty_fut"]
        self.known = parse(self.rows,self.t.date(),65,False,self.t)
        self.depth.minutes.scale["58875"]=1
        for ts,bar in self.known.items():
            self.depth.minutes.closed["58875"][ts]=(*bar[:4],bar[4]*65,None)
        self.feed=Feed(Mock(),self.depth)
        self.feed.backup=self.b
        self.feed._angel=Mock(side_effect=HistoryThrottle())
        self.read=Mock(return_value={"candles":self.rows[::-1]})

    def test_no_secret_no_network(self):
        with patch.dict(os.environ,{"UPSTOX_ANALYTICS_TOKEN":" "}), patch("requests.get") as http:
            self.assertIsNone(configured(self.depth,Mock()))
            verify()
            http.assert_not_called()

    def test_reject_foreign_token_expiry_lot_and_duplicate(self):
        a=dict(exch_seg="NFO",name="NIFTY",token="58875",expiry="29DEC2026",lotsize="65",
               instrumenttype="FUTIDX",symbol="NIFTY29DEC26FUT")
        u=dict(segment="NSE_FO",instrument_type="FUT",underlying_symbol="NIFTY",
               exchange_token="58875",instrument_key="NSE_FO|58875",lot_size=65,
               expiry=int(datetime(2026,12,29,12,tzinfo=IST).timestamp()*1000))
        self.assertIn("58875",contracts([a],[u],self.t.date()))
        for source in ([u,u],[dict(u,lot_size=75)],[dict(u,expiry=0)],
                       [dict(u,instrument_key="NSE_FO|77")],[dict(u,underlying_symbol="BANKNIFTY")]):
            self.assertNotIn("58875",contracts([a],source,self.t.date()))

    def test_missing_bar_restored_but_forming_bar_never_used(self):
        self.b.get=self.read
        end=self.t-MIN
        del self.depth.minutes.closed["58875"][end]
        result=self.feed.download("58875",end,self.t,"NFO",monotonic()+3)
        self.assertEqual(result,{end:self.known[end][:5]})
        self.assertEqual(self.b.repairs,1)
        self.feed.download("58875",end,self.t,"NFO",monotonic()+3)
        self.assertEqual(self.b.repairs,1)
        evidence=self.b.evidence()
        self.assertEqual(evidence["gaps"],["58875@10:29"])
        self.assertEqual(evidence["supplied"],{"58875@10:29":"NFO"})
        self.assertNotIn("not-a-credential",str(evidence))
        self.assertIn("NSE_FO%7C58875",self.read.call_args.args[0])
        self.assertIsNone(self.b.compare("58875",end,self.known[end][3],0))
        self.assertEqual(self.depth.latest,{})

    def test_primary_unchanged_and_conflict_blocks_fallback(self):
        self.b.get=self.read
        t=self.t-MIN
        observed={t:self.known[t][:5]}
        self.assertIs(self.b.repair("58875",t,t,"NFO",monotonic()+1,observed),observed)
        self.read.assert_not_called()
        self.depth.minutes.closed["58875"][t]=(0,0,0,0,0,None)
        with self.assertRaises(HistoryThrottle):
            self.feed.download("58875",t,t,"NFO",monotonic()+1)
        self.assertEqual(self.b.rejected,1)

    def test_no_independent_overlap_or_expired_deadline(self):
        self.b.get=self.read
        self.depth.minutes.closed.clear()
        t=self.t-MIN
        self.assertFalse(self.b.repair("58875",t,t,"NFO",monotonic()-1,{}))
        self.read.assert_not_called()
        self.assertFalse(self.b.repair("58875",t,t,"NFO",monotonic()+1,{}))

    def test_malformed_and_fractional_data(self):
        for data in (self.rows*2,[[*self.rows[0][:5],1,0]],
                     [[*self.rows[0][:3],-5,*self.rows[0][4:]]]):
            with self.assertRaises(ValueError):
                parse(data,self.t.date(),65,False,self.t)

    def test_v3_observation_never_routes_to_execution(self):
        msg=Response(type=1,ts=int(self.t.replace(tzinfo=IST).timestamp()*1000))
        entry=msg.feeds.add(key="NSE_FO|58875")
        row=self.known[self.t-MIN]
        entry.value.full.market.bars.ohlc.add(interval="I1",open=row[0],high=row[1],low=row[2],
                                              close=row[3],vol=int(row[4]*65),ts=msg.ts-60000)
        self.b.observe(msg.SerializeToString(),{entry.key:"58875"})
        self.assertEqual(self.b.matches,1)
        self.assertEqual(self.b.evidence()["minutes"],["10:30"])
        self.assertFalse(self.b.evidence()["supplied"])
        self.assertEqual(self.depth.latest,{})
        self.b.last_packet=None
        msg.ts-=6000
        self.b.observe(msg.SerializeToString(),{entry.key:"58875"})
        self.assertIsNone(self.b.last_packet)

    def test_sealed_socket_fills_hole_without_http_or_future_oi(self):
        t=self.t-MIN
        del self.depth.minutes.closed["58875"][t]
        self.b.sealed["58875"]={ts:(*bar[:5],None) for ts,bar in self.known.items()}
        self.b.get=Mock(side_effect=TimeoutError)
        actual=self.feed.download("58875",t,t,"NFO",monotonic()+1)
        self.assertEqual(actual[t],self.known[t][:5])
        self.b.get.assert_not_called()
        self.assertIsNone(self.b.oi("58875",t,monotonic()+1))

    def test_auth_failure_disables_backup_without_leaking_credentials(self):
        with patch("requests.get",return_value=Mock(status_code=401)) as http:
            for i in range(2):
                with self.assertRaises(ConnectionError):
                    self.b.get("feed/market-data-feed/authorize",2)
            self.assertEqual(http.call_count,1)
            self.assertFalse(http.call_args.kwargs["allow_redirects"])
            self.assertNotIn(self.b._token,str(self.b.notify.call_args))
            self.assertTrue(self.b.invalid)

    def test_foreign_websocket_redirect_rejected(self):
        self.b.get=Mock(return_value={"authorized_redirect_uri":"wss://upstox.com.invalid/path"})
        with self.assertRaises(ValueError):
            self.b.socket()
