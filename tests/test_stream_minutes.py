"""Protocol and control flow fixtures only. No strategy performance from fixture prices."""
import struct
import unittest
from datetime import datetime,timedelta
from unittest.mock import Mock,patch

from src.data.paper_depth import IST,MarketDepth
from src.data.stream_minutes import SPOT, MIN
from src.data.session_feed import CandleFeed
from src.data.real_option_feed import select_real_portfolio_strike
from src.missed_scans import review,review_needed,EVALUATE
import pandas as pd


class StreamTests(unittest.TestCase):
    def setUp(self):
        self.end = datetime(2026,12,18,14,59)
        self.now = self.end+MIN+timedelta(seconds=5)
        self.api = Mock()
        self.depth = MarketDepth(self.api)
        self.feed = CandleFeed(self.api,now=lambda:self.now)
        self.feed.parallel_books = True
        self.feed.depth = self.depth
        self.m = self.depth.minutes

    def tick(self, token, second, price, total, oi=11000):
        ts = self.end + timedelta(seconds=second)
        data = bytearray(51 if token==SPOT else 379)
        data[:2] = bytes((1,1) if token==SPOT else (3,2))
        data[2:2+len(token)] = token.encode()
        millis = int(ts.replace(tzinfo=IST).timestamp()*1000)
        struct.pack_into("<qq",data,35,millis,round(price*100))
        if token!=SPOT:
            struct.pack_into("<q",data,67,total)
            struct.pack_into("<qq",data,123,millis,oi)
        self.m.packet(bytes(data),ts,IST)

    def series(self,token,price,units=1):
        for n in range(-65,60,5):
            self.tick(token,n,price,(100+n//5)*units)
        self.tick(token,60,price+10,112*units,5)
        self.m.reconcile(token,[(self.end-MIN,price,12*65)],65)

    def test_completed_and_calibrated_only(self):
        self.series("1",81.)
        self.assertEqual(self.m.lookup("1",self.end,self.end)[0][1:],[81.,81.,81.,81.,780])
        self.assertEqual(self.depth.signal_oi("1",self.end),11000)
        self.assertIsNone(self.m.lookup("1",self.end,self.end+MIN))
        self.m.reconcile("1",[(self.end,82,780)],65)
        self.assertIsNone(self.m.signal("1",self.end))
        self.assertEqual(self.m.summary()["mismatch"],1)
        self.series("2",77,65)
        self.assertEqual(self.m.lookup("2",self.end,self.end)[0][-1],780)
        self.m.reset()
        self.assertIsNone(self.m.lookup("2",self.end,self.end))

    def test_gap_late_and_volume_reset(self):
        for token in ("1","2","3"):
            for n in range(-65,61,5):
                if token=="1" and n==10:
                    continue
                if token=="2" and n==10:
                    self.tick(token,1,81,100)
                self.tick(token,n,81,2 if token=="3" and n==10 else 100+n//5)
            self.m.reconcile(token,[(self.end-MIN,81,780)],65)
            self.assertIsNone(self.m.lookup(token,self.end,self.end))

    def test_spot_hot_path_and_reconnect(self):
        self.series(SPOT,25600.)
        self.feed.spot_seeded=True
        params=dict(exchange="NSE",symboltoken=SPOT,fromdate="2026-12-18 14:58",todate="2026-12-18 14:59")
        response=self.feed.spot(params)
        self.assertEqual(len(response["data"]),2)
        self.assertEqual(response["data"][-1][4:], [25600.,0])
        self.api.getCandleData.assert_not_called()
        self.m.reset()
        self.api.getCandleData.return_value=dict(status=True,data=[[params["todate"],1,1,1,1,0]])
        self.feed.spot(params)
        self.api.getCandleData.assert_called_once()

    @staticmethod
    def lookup(day,k,side,expiry_rank):
        return dict(token=str(k),symbol=str(k)+side,lotsize=65,expiry_date=day+10*timedelta(days=1))

    def test_two_books_no_rest_under_throttle(self):
        self.api.getCandleData.side_effect=RuntimeError("429")
        for k in range(25500,26101,50):
            self.series(str(k),81. if k==26100 else 160.)
        with patch("src.data.real_option_feed.get_option_contract_by_rank",self.lookup):
            for b in "AB":
                self.feed.book=b
                selected=select_real_portfolio_strike(self.feed,self.end.date(),25600.,self.end,"CE",2,
                          min_prem=25.,max_budget=6000.,target_prem=80.,require_live_contract=True)
                self.assertEqual(selected["strike"],26100)
                self.assertEqual(self.feed.scan["screened"],12)
                self.assertEqual(self.feed.scan["shared_grid"],b=="B")
            self.now=self.now.replace(second=56)
            self.assertFalse(self.feed.chain(self.end.date(),list(range(25500,26101,50)),"CE",2,
                self.end.replace(hour=9,minute=15),self.end,target=80.,floor=25.,budget=6000.))
        self.api.getCandleData.assert_not_called()

    def test_after_restart_spot_seed_and_closed_boundary(self):
        self.series(SPOT,25600.)
        self.m.scale.clear()
        self.api.getCandleData.return_value=dict(status=True,data=[
            ["2026-12-18 14:59",25600,25600,25600,25600,0]])
        params=dict(exchange="NSE",symboltoken=SPOT,fromdate="2026-12-18 14:58",todate="2026-12-18 14:59")
        self.feed.spot(params)
        self.assertEqual(self.api.getCandleData.call_args.args[0]["fromdate"],"2026-12-18 09:15")
        self.assertTrue(self.m.summary()["spot_ready"])
        self.assertEqual(self.m.summary()["last"]["spot"],"14:59")
        self.feed.spot_seeded=True
        self.feed.spot(params)
        self.api.getCandleData.assert_called_once()

    def test_calibration_rotates_beyond_target_without_extra_requests(self):
        self.now = self.end.replace(minute=42,second=5)
        self.m.scale["25600"]=1
        self.depth.latest = {token:Mock(asks=[(price,65)],timestamp=self.now)
                             for token,price in [("25600",83),("25500",260)]}
        with patch.object(self.feed,"bars",return_value=None) as read:
            self.feed.calibrate(self.now.date(),25600,self.now,self.depth,self.lookup)
            read.assert_called_once()
            self.assertEqual(read.call_args.args[0]["token"],"25500")
            self.assertTrue(read.call_args.kwargs["refresh"])
            self.feed.calibrate(self.now.date(),25600,self.now.replace(hour=15,minute=0),self.depth,self.lookup)
            read.assert_called_once()

    def test_rest_prefix_ws_tail_and_gap_repair(self):
        self.series("1",80)
        start = self.end.replace(hour=9,minute=15)
        contract = self.lookup(start.date(),1,"CE",2)
        self.api.getCandleData.return_value=dict(status=True,data=[
            [start.isoformat(),70,71,70,70,10],[(self.end-MIN).isoformat(),80,80,80,80,12]])
        self.feed.bars(contract,start,self.end-MIN,self.now+MIN,refresh=True)
        frame=self.feed.bars(contract,start,self.end,self.now+MIN)
        self.assertEqual(frame.volume.tolist(),[650,780,780])
        self.assertEqual(self.feed.requests,1)
        self.m.reset()
        self.api.getCandleData.return_value=dict(status=True,data=[[self.end.isoformat(),81,81,81,81,1]])
        frame=self.feed.bars(contract,start,self.end,self.now+MIN)
        self.assertEqual(frame.iloc[-1].close,81)
        self.assertEqual(self.feed.requests,2)

    def test_after_close_priority_and_unknowns(self):
        feed=Mock(day="2026-12-18")
        feed.day="2026-12-18"
        spot=pd.DataFrame({"timestamp":[self.end]})
        self.assertTrue(review_needed([],"B",feed.day))
        with patch.dict(EVALUATE,dict(p1=Mock(return_value=None),p4=Mock(return_value=None),
                                        p3=Mock(side_effect=ValueError),p2=Mock())):
            result=review(feed,spot,[],"B")
            self.assertIn("P3 priority unresolved",result)
            EVALUATE["p2"].assert_not_called()
            EVALUATE["p2"].return_value=None
            result=review(feed,spot,[],"E")
            self.assertIn("15:00 P2 · No signal",result)
            EVALUATE["p2"].assert_called_once()

    def test_noon_warm_covers_both_ranks_before_signal_minute(self):
        def instrument(day,k,side,expiry_rank):
            return dict(token=str(expiry_rank*1000000+k*10+(side=="PE")))
        with patch("src.data.real_option_feed.get_option_contract_by_rank",instrument):
            for minute in (13,14):
                self.depth.tokens.clear()
                self.feed.warm(self.now.date(),25600,self.now.replace(hour=12,minute=minute),self.depth)
                self.assertEqual(len(self.depth.tokens),70)
                self.assertEqual({token[0] for token in self.depth.tokens},{"1","2"})
                self.api.getCandleData.assert_not_called()

    def test_socket_watch_does_not_treat_heartbeat_as_market_data(self):
        watch = self.depth.recovery_action
        self.assertIsNone(watch(self.now.replace(hour=8),True,500,500))
        self.assertIsNone(watch(self.now,False,0,80))
        self.assertEqual(watch(self.now,True,0,26),"reconnect")
        self.assertEqual(watch(self.now,True,46,0),"spot")
        self.assertIsNone(watch(self.now,True,4,3))

    def test_partial_spot_request_recovers_on_delayed_seal(self):
        self.feed.spot_seeded = True
        def late(params):
            self.series(SPOT,25600.)
            raise RuntimeError("429")
        self.api.getCandleData.side_effect=late
        self.feed.sleep=lambda _: self.fail("throttle sleep despite confirmed spot")
        params=dict(exchange="NSE",symboltoken=SPOT,fromdate="2026-12-18 14:58",todate="2026-12-18 14:59")
        self.assertEqual(self.feed.spot(params)["data"][-1][4],25600.)
        self.assertEqual(self.feed.requests,1)
