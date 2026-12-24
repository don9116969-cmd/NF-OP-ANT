"""Paper-only feed regressions. No network requests or account mutation."""
import csv
from datetime import datetime, timedelta
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import Mock, patch

import pandas as pd
from src.data.history_gate import HistoryGate, HistoryThrottle, purpose
from src.data.upstox_backup import parse
from src.growth.feed import Feed
from src.growth.hybrid import live_start
from src.growth.stream_minutes import StreamMinutes, SPOT, MIN


class LiveBudget(unittest.TestCase):
    def setUp(self):
        self.stream = StreamMinutes(snap_units=True)
        self.feed = Feed(Mock(), Mock(minutes=self.stream))
        self.tape = self.feed.tape
        self.tape.watch("58875",65)
        with Path(__file__).with_name("stream_recorded.csv").open() as f:
            self.data = {datetime.fromisoformat(r[1]):tuple(map(float,r[2:7]))
                         for r in csv.reader(f) if r[0]=="nifty_fut"}
        self.start, self.end = min(self.data),max(self.data)
        self.enterContext(patch("src.growth.feed.ist_now",return_value=self.end))
        self.enterContext(patch("src.growth.tape.ist_now",return_value=self.end))

    def test_current_bar_never_reused_and_cache_isolated(self):
        self.feed._angel=Mock(side_effect=lambda k,l,r,*_:{t:b for t,b in self.data.items() if l<=t<=r})
        for end in (self.end-MIN,self.end-MIN,self.end,self.end):
            self.feed.download("58875",self.start,end,"NFO",None)
        calls=self.feed._angel.call_args_list
        self.assertEqual(len(calls),3)
        self.assertEqual([c.args[1] for c in calls],[self.start,self.end,self.end])
        self.feed.download("other",self.start,self.end-MIN,"NFO",None)
        self.assertEqual(self.feed._angel.call_count,4)

    def test_f1_gap_only_and_no_partial_rest(self):
        for t,(o,h,l,c,v) in self.data.items():
            self.stream.closed["58875"][t]=(o,h,l,c,v*65,None)
        self.stream.scale["58875"]=1
        hole=self.start+2*MIN
        del self.stream.closed["58875"][hole]
        self.stream.closed["58875"].pop(self.end)
        bar=self.data[self.end]
        self.stream.current["58875"]=dict(minute=self.end,valid=True,prices=bar[:4],base=0,total=bar[4]*65)
        self.tape.download=Mock(return_value={hole:self.data[hole]})
        params=dict(symboltoken="58875",exchange="NFO",fromdate=str(self.start),todate=str(self.end))
        result=self.tape.f1(params)
        self.assertEqual(self.tape.download.call_args.args[1:3],(hole,hole))
        self.assertEqual([tuple(row[1:]) for row in result["data"]],list(self.data.values()))
        self.assertEqual(self.tape.f1(params),result)
        self.tape.download.assert_called_once()

    def test_retry_after_minute_rollover_requires_completed_bar(self):
        params=dict(symboltoken="58875",exchange="NFO",fromdate=str(self.end),todate=str(self.end))
        row=self.data[self.end]
        forming=(*row[:4],0.)
        self.tape.download=Mock(side_effect=[{self.end:forming},{self.end:row}])
        self.assertEqual(self.tape.f1(params)["data"][0][-1],0)
        with patch("src.growth.tape.ist_now",return_value=self.end+MIN):
            self.assertEqual(tuple(self.tape.f1(params)["data"][0][1:]),row)
            self.assertEqual(self.tape.download.call_count,2)

    def test_missing_repair_row_never_returns_partial_interval(self):
        self.stream.scale["58875"]=1
        self.stream.closed["58875"][self.start]=(*self.data[self.start][:4],65,None)
        self.tape.download=Mock(return_value={})
        with self.assertRaisesRegex(ConnectionError,"incomplete gap"):
            self.tape.read("58875",self.start,self.end-MIN,"NFO")
        self.tape.download.return_value={t:r for t,r in self.data.items() if t<self.end}
        self.tape.read("58875",self.start,self.end-MIN,"NFO")
        self.assertEqual(self.tape.download.call_args.args[1:3],(self.start,self.end-MIN))

    def test_units_on_first_minute_and_disconnect(self):
        t=self.start.replace(hour=9,minute=15)
        row=self.data[self.start]
        for i in range(61):
            ts=t+timedelta(seconds=i)
            self.stream.observe("58875",ts,row[0],65,ts,None)
        self.assertEqual(self.tape.read("58875",t,t,"NFO")[t][4],1)
        self.feed.fetch.assert_not_called()
        self.stream.reset()
        self.assertIsNone(self.stream.lookup("58875",t,t))

    def test_wrong_units_or_gap_cannot_establish_trust(self):
        for volume,skip in [(42,False),(65,True)]:
            self.stream.reset()
            t=self.start.replace(hour=9,minute=15)
            for i in range(61):
                if skip and 10<=i<20:
                    continue
                ts=t+timedelta(seconds=i)
                self.stream.observe("58875",ts,self.data[self.start][0],volume,ts,None)
            self.assertIsNone(self.stream.lookup("58875",t,t))

    def test_prior_day_reuse_requires_complete_close(self):
        t=self.start.replace(hour=15,minute=25)
        opening=(t+timedelta(days=1)).replace(hour=9,minute=15)
        f=pd.DataFrame(list(self.data.values())[:5],columns=["open","high","low","close","volume"])
        f["timestamp"]=pd.date_range(t,periods=5,freq="min")
        self.assertEqual(live_start(f,t,opening),opening)
        self.assertEqual(live_start(f.drop(2),t,opening),t)
        self.assertEqual(live_start(f,t,opening+timedelta(days=1)),t)

    def test_backup_skips_empty_minutes_without_filling(self):
        rows=[[t.isoformat()+"+05:30",*b[:4],b[4]*65,0] for t,b in self.data.items()]
        rows[1][5]=0
        bars=parse(rows,self.start.date(),65,False,self.end)
        self.assertEqual(len(bars),4)
        self.assertNotIn(self.start+MIN,bars)
        self.assertNotIn(self.end,bars)
        with self.assertRaises(ValueError):
            parse(rows+[rows[1]],self.start.date(),65,False,self.end)

    def test_cooldown_and_priority(self):
        gate=HistoryGate()
        gate.next_at=time.monotonic()+.12
        gate.interval=.02
        order=[]
        def job(name,priority):
            with purpose(name,priority):
                gate.read(lambda p:order.append(name),{})
        a=threading.Thread(target=job,args=("warmup",2))
        a.start()
        job("F1",0)
        a.join(3)
        self.assertEqual(order,["F1","warmup"])
        self.assertEqual(gate.report()["by_task"],{"F1":1,"warmup":1})

    def test_throttle_cannot_break_global_limit(self):
        gate=HistoryGate()
        with purpose("strike_grid"), self.assertRaises(HistoryThrottle):
            gate.read(lambda p:dict(status=False,statusCode=429),{},attempts=1)
        with purpose("F1",0), self.assertRaises(TimeoutError):
            gate.read(lambda p:self.fail("bypassed cooldown"),{},deadline=time.monotonic()+.1)
        self.assertEqual(gate.report()["throttled_by_task"],{"strike_grid":1})
        self.assertFalse(gate.waiting)

    def test_conflicting_gap_falls_back_to_one_source(self):
        self.stream.scale["58875"]=1
        for t in (self.start,self.start+2*MIN,self.start+4*MIN):
            self.stream.closed["58875"][t]=(*self.data[t][:4],65,None)
        self.tape.download=Mock(side_effect=lambda token,a,b,*_:{t:r for t,r in self.data.items() if a<=t<=b})
        with self.assertRaises(ConnectionError):
            self.tape.read("58875",self.start,self.end-MIN,"NFO")
        result=self.tape.read("58875",self.start,self.end-MIN,"NFO")
        self.assertEqual(self.tape.download.call_args.args[1:3],(self.start,self.end-MIN))
        self.assertEqual(result[self.start],self.data[self.start])

    def test_no_background_strike_probes_in_unified_mode(self):
        self.tape.probe=Mock()
        day=self.start.replace(hour=9,minute=15)-timedelta(days=25)
        self.feed.prefix[SPOT,day]={self.start:self.data[self.start]}
        self.feed.prepare(self.start,[])
        self.tape.probe.assert_not_called()
        self.feed.fetch.assert_not_called()

    def test_p4_price_cap_and_oi_screening(self):
        from src.data.live_feed import LiveFeed
        from src.data.paper_depth import MarketDepth
        from src.data.real_option_feed import select_real_portfolio_strike
        token="43994"
        end=self.end.replace(hour=11,minute=34)
        depth=MarketDepth(Mock(),live=True)
        depth.connected.set()
        feed=LiveFeed(depth,"unused",lambda:end+MIN)
        feed.sleep=lambda _:None
        feed.grid_repair=Mock(side_effect=AssertionError("unnecessary grid read"))
        def contract(day,k,side,expiry_rank):
            return dict(token=token if k==25050 else str(k),symbol=str(k)+side,
                        lotsize=65,expiry_date=day+timedelta(days=12))
        for k in range(24850,25451,50):
            key=contract(end.date(),k,"PE",2)["token"]
            # Boundary fixtures exercise the debit and OI gates only.
            price=81.20 if key==token else 90.
            depth.minutes.scale[key]=1
            depth.minutes.closed[key][end]=(price,price,price,price,65,9999 if key==token else 84825)
        with patch("src.data.real_option_feed.get_option_contract_by_rank",contract):
            result=select_real_portfolio_strike(feed,end.date(),25347.10,end,"PE",2,
                min_prem=65.,max_budget=6000.,target_prem=85.,require_opt_vwap=True,require_live_contract=True)
        self.assertIsNone(result)
        self.assertEqual(feed.scan["screened"],13)
        self.assertEqual(feed.scan["oi_screened"],1)
