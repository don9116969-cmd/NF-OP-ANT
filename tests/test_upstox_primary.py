import os
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch, Mock
from src.data.upstox_primary import UpstoxReader, IST, Response
from src.data.paper_depth import MarketDepth


class PrimaryTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, NFOP_NINE="1",NFOP_DATA_PROVIDER="UPSTOX",
                                   UPSTOX_ANALYTICS_TOKEN="fixture",ALLOW_REAL_ORDERS="0",TRADING_MODE="PAPER"))
        self.enterContext(patch("src.data.upstox_primary.saved_contracts",return_value=[]))
        self.t=datetime(2026,12,28,9,15,1)
        self.r=UpstoxReader(Mock(),lambda:self.t)
        self.depth=MarketDepth(self.r,live=True)
        self.r.depth=self.depth
        self.depth.connected.set()
        self.depth.track_open("43990")
        self.r.register([dict(symbol="NIFTY05JAN2725000PE",exch_seg="NFO",expiry="05JAN2027",token="43990",lotsize="65")])

    def message(self):
        msg=Response(type=1, ts=int(self.t.replace(tzinfo=IST).timestamp()*1000))
        for key in ("NSE_INDEX|Nifty 50","NSE_INDEX|Nifty Bank"):
            entry=msg.feeds.add(key=key)
            entry.value.full.index.ltpc.ltp=25000
        m=msg.feeds.add(key="NSE_FO|43990").value.full.market
        m.ltpc.ltp=87.55
        m.ltpc.ltt=msg.ts
        m.vtt=650
        m.oi=20000
        m.levels.quotes.add(bidQ=65,bidP=87.50,askQ=130,askP=87.60)
        return msg

    def deliver(self,msg):
        self.r.packet(msg.SerializeToString(),{key:token for token,(key,_) in self.r.feed.mapping.items()})

    def test_live_depth_indices_and_saved_exit(self):
        self.deliver(self.message())
        book=self.depth.snapshot("43990",self.t,False)
        self.assertEqual(book.asks,((87.60,130),))
        self.assertEqual(self.depth.transfer_ticks("43990"),[(self.t,87.50)])
        self.assertIn("99926000",self.depth.minutes.current)
        self.assertIn("99926009",self.depth.growth_minutes.current)
        self.assertEqual(self.depth.minutes.current["43990"]["oi"],20000)
        self.assertFalse(hasattr(self.r,"placeOrder"))
        self.t+=timedelta(seconds=4)
        self.assertFalse(self.r.ltpData("NFO","NIFTY05JAN2725000PE","43990")["status"])

    def test_stale_crossed_initial_and_unknown_do_not_fill(self):
        for kind in ("stale","crossed","initial","unknown"):
            msg=self.message()
            if kind=="initial": msg.type=0
            if kind=="stale": msg.ts-=6000
            if kind=="unknown": msg.feeds[-1].key="NSE_FO|1"
            if kind=="crossed": msg.feeds[-1].value.full.market.levels.quotes[0].bidP=90
            self.deliver(msg)
        self.assertIsNone(self.depth.snapshot("43990",self.t,False))
        self.assertEqual(self.depth.transfer_ticks("43990"),[])

    def test_completed_minutes_only_and_convert_once(self):
        self.t=datetime(2026,12,28,9,16,3)
        params=dict(exchange="NFO",symboltoken="43990",interval="ONE_MINUTE",
                    fromdate="2026-12-28 09:15",todate="2026-12-28 09:16")
        self.r.feed.get=Mock(return_value={"candles":[
            ["2026-12-28T09:16:00+05:30",90,91,89,91,130,12000],
            ["2026-12-28T09:15:00+05:30",87,89,86,88,650,11000]]})
        data=self.r.getCandleData(params)["data"]
        self.assertEqual(len(data),1)
        self.assertEqual(data[0][-1],10)
        self.assertEqual(self.r.getOIData(params)["data"][0]["oi"],11000)
        self.r.feed.get.assert_called_once()

    def test_held_partial_cache_does_not_freeze_next_request(self):
        self.t=datetime(2026,12,28,9,17,3)
        params=dict(exchange="NFO",symboltoken="43990",interval="ONE_MINUTE",
                    fromdate="2026-12-28 09:15",todate="2026-12-28 09:15")
        one=["2026-12-28T09:15:00+05:30",87,89,86,88,650,11000]
        two=["2026-12-28T09:16:00+05:30",90,91,89,91,130,12000]
        self.r.feed.get=Mock(side_effect=[{"candles":[one]}, {"candles":[one,two]}])
        self.assertEqual(len(self.r.getCandleData(params)["data"]),1)
        params["todate"]="2026-12-28 09:16"
        self.assertEqual(len(self.r.getCandleData(params)["data"]),2)
        self.assertEqual(self.r.feed.get.call_count,2)

    def test_f1_opening_print_and_reconnect(self):
        self.r.register([dict(symbol="NIFTY29DEC26FUT",exch_seg="NFO",expiry="29DEC2026",token="58875",lotsize="65")])
        self.depth.track_open("58875")
        with patch("threading.Thread.start"):
            self.r.start(self.depth)
        msg=self.message()
        msg.feeds[-1].key="NSE_FO|58875"
        self.deliver(msg)
        stream=self.depth.growth_minutes
        minute=self.t.replace(second=0)
        self.assertTrue(stream.current_bar("58875",minute))
        self.assertTrue(stream.current_bar("99926000",minute))
        self.assertNotIn(minute,stream.closed["58875"])
        self.depth.disconnect(0)
        self.assertFalse(stream.current_bar("58875",minute))
        self.assertIsNone(self.depth.snapshot("58875",self.t,False))
        self.assertIn("58875",self.depth.transfer)

    def test_exchange_minute_sealed_only_after_close(self):
        self.t+=timedelta(minutes=1)
        msg=self.message()
        bars=msg.feeds[-1].value.full.market.bars.ohlc
        for offset in (0,60000):
            bars.add(interval="I1",ts=msg.ts-1000-offset,open=87,high=90,low=86,close=88,vol=130)
        self.deliver(msg)
        end=self.t.replace(second=0)
        prev=end-timedelta(minutes=1)
        self.assertEqual(self.r.sealed("43990",prev,end),{prev:(87,90,86,88,2)})
        bars[-1].high=91
        self.r._remember_closed("43990",end,bars)
        self.assertFalse(self.r.sealed("43990",prev,end))

    def test_first_late_futures_print_requires_one_lot_proof(self):
        self.r.register([dict(symbol="NIFTY29DEC26FUT",exch_seg="NFO",expiry="29DEC2026",token="58875",lotsize="65")])
        self.depth.watch_priority("58875")
        def tick(at,volume):
            self.t=at
            msg=self.message()
            msg.feeds[-1].key="NSE_FO|58875"
            msg.feeds[-1].value.full.market.vtt=volume
            self.deliver(msg)
        boundary=self.t.replace(minute=20,second=0)
        tick(boundary-timedelta(seconds=1),650)
        tick(boundary+timedelta(seconds=12),715)
        self.assertEqual(self.r.opens["58875"],(boundary,87.55))
        later=boundary+timedelta(minutes=5)
        tick(later-timedelta(seconds=1),780)
        tick(later+timedelta(seconds=12),910)
        self.assertNotEqual(self.r.opens["58875"][0],later)
        # Even a fast packet is not proof when several lots traded.
        boundary=later+timedelta(minutes=5)
        tick(boundary-timedelta(seconds=1),975)
        tick(boundary+timedelta(seconds=1),1170)
        self.assertNotEqual(self.r.opens["58875"][0],boundary)

    def test_stalled_bank_or_derivatives(self):
        self.assertTrue(self.r.stalled(50,49,{"n":49,"b":1},49,200))
        self.assertTrue(self.r.stalled(50,49,{"n":49,"b":48},15,200))
        self.assertFalse(self.r.stalled(50,49,{"n":49,"b":48},49,200))

    def test_no_duplicate_or_reversed_book(self):
        msg=self.message()
        self.deliver(msg)
        self.deliver(msg)
        msg.ts-=500
        msg.feeds[-1].value.full.market.ltpc.ltt=msg.ts
        self.deliver(msg)
        self.assertEqual(len(self.depth.transfer_ticks("43990")),1)

    def test_paper_only(self):
        with patch.dict(os.environ,ALLOW_REAL_ORDERS="1"),self.assertRaises(RuntimeError):
            UpstoxReader(Mock())

    def test_no_angel_login_on_primary_route(self):
        import live_paper_trader as live
        with patch.object(live,"SmartConnect",side_effect=AssertionError),patch.object(
                live.LivePaperTrader,"connect_upstox",return_value=True) as start:
            self.assertTrue(live.LivePaperTrader.connect_angel_one(live.LivePaperTrader.__new__(live.LivePaperTrader)))
            start.assert_called_once()
