"""Offline stream acceptance checks using recorded minute bars and wire fixtures."""
import csv
from datetime import datetime, timedelta
from pathlib import Path
import struct
import unittest
from unittest.mock import Mock, patch

from src.growth.feed import Feed, MIN
from src.data.paper_depth import MarketDepth, IST
from src.growth.stream_minutes import SPOT, BANK
from src.data.history_gate import HistoryThrottle


class TestStreamRouting(unittest.TestCase):
    def setUp(self):
        self.api = Mock()
        self.depth = MarketDepth(self.api,live=True)
        from src.growth.stream_minutes import StreamMinutes
        self.depth.minutes = StreamMinutes()
        self.feed = Feed(self.api,self.depth)
        self.tape = self.feed.tape
        self.stream = self.depth.minutes
        self.t = datetime(2026,12,21,10,29)

    def recorded(self, name):
        # Frozen from the three checked-in real CSVs at 73e392b. The
        # rolling futures file is replaced on expiry. Only use the final open.
        with Path(__file__).with_name("stream_recorded.csv").open() as f:
            return {datetime.fromisoformat(r[1]):tuple(map(float,r[2:7])) for r in csv.reader(f)
                    if r[0]==name}

    def seed(self, token, name, lot):
        rows = self.recorded(name)
        self.assertEqual(len(rows),6)
        for t,(o,h,l,c,v) in rows.items():
            self.stream.closed[token][t] = (o,h,l,c,v*lot,None)
        _,_,_,c,v = rows[self.t]
        self.stream.reconcile(token,[(self.t,c,v*lot)],lot)
        return rows

    def test_both_index_wire_routes_and_silent_gap(self):
        for token in (BANK,SPOT):
            for i in range(-1,61):
                t = self.t+timedelta(seconds=i)
                msg = struct.pack("<BB25sqqq",1,1,token.encode(),i,
                                  int(t.replace(tzinfo=IST).timestamp()*1000),2558135)
                self.assertEqual(self.stream.packet(msg,t,IST),token)
            self.assertEqual(self.tape.read(token,self.t,self.t,"NSE")[self.t][3],25581.35)
            self.stream.observe(token,self.t+2*MIN,25581.35,0,self.t+2*MIN,None)
            self.assertIsNone(self.stream.lookup(token,self.t+MIN,self.t+MIN))
        self.api.getCandleData.assert_not_called()

    def test_real_f1_boundaries_and_bank_stream_no_history(self):
        for token,name,lot in ((SPOT,"nifty",1),("58875","nifty_fut",65),(BANK,"banknifty",1)):
            if lot>1:
                self.tape.watch(token,lot)
            rows = self.seed(token,name,lot)
            now = self.t+MIN
            bar = rows[now]
            self.stream.closed[token].pop(now)
            self.stream.current[token] = dict(valid=True,minute=now,prices=bar[:4],total=bar[4]*lot,base=0)
            with patch("src.growth.tape.ist_now",return_value=now):
                got = self.tape.f1(dict(symboltoken=token,exchange="NFO" if lot>1 else "NSE",
                                        fromdate=str(now-5*MIN),todate=str(now)))["data"]
            self.assertEqual(len(got),6)
            for t,*values in got:
                self.assertEqual(tuple(values),rows[datetime.fromisoformat(t)])
        self.api.getCandleData.assert_not_called()

    def test_scale_and_reconnect(self):
        self.tape.watch("58875",65)
        rows = self.seed("58875","nifty_fut",65)
        t = self.t
        self.tape.download = Mock(return_value={t:rows[t]})
        self.stream.reconcile("58875",[(t,rows[t][3],-1)],65)
        self.assertEqual(self.tape.read("58875",t,t,"NFO")[t],rows[t])
        self.tape.download.assert_called_once()
        self.stream.reset()
        self.tape.download.side_effect = HistoryThrottle()
        with self.assertRaises(HistoryThrottle):
            self.tape.read("58875",t,t,"NFO")
        self.assertFalse(self.stream.scale)

    def test_all_option_scans_route_and_normalize_once(self):
        t = self.t
        for slot in ("NIFTY","E4","BN1","Buffer"):
            n = slot=="NIFTY"
            t = self.t if n else self.t.replace(hour=9,minute=15)+{"BN1":354,"E4":339,"Buffer":359}[slot]*MIN
            chain = {}
            for k in (24900,25000,25100):
                for side in ("CE","PE"):
                    token = str(k+int(side=="PE"))
                    chain[k,side] = token,65,"fixture","2026-12-29"
                    for i in range(61):
                        self.stream.closed[token][t-i*MIN] = (90.,91.,89.,90.,6500,None)
                    self.stream.reconcile(token,[(t,90.,6500)],65)
            self.feed.chains[n] = chain
            self.feed.nifty = lambda end:{end:("CE",25000)}
            prior = t.replace(day=18,hour=9,minute=15)
            start = t.replace(hour=9,minute=15)
            self.feed.prefix[BANK,start-timedelta(days=8)] = {
                **{prior+i*MIN:(24900,24950,24800,24900,0) for i in range(375)},
                **{start+i*MIN:(24500,25000,24490,24500+500*i/359,0) for i in range(360)}}
            with patch("src.growth.feed.ist_now",return_value=t+MIN):
                result = self.feed.scan(t,slot)
                self.assertEqual(result["liq"],6500)
                self.assertEqual(result["slot"],slot)
        self.api.getCandleData.assert_not_called()

    def test_bank_warmup_only_uses_completed_minutes(self):
        opening = self.t.replace(hour=9,minute=15)
        end = opening+329*MIN
        target = opening+359*MIN
        self.feed.chains[False] = {(62900,"PE"):("59936",30,"PE","2026-12-29")}
        self.feed.prefix[BANK,opening-timedelta(days=8)] = {end:(62900.,62900.,62900.,62900.,0.)}
        self.tape.repair = Mock(return_value={t:(100.,100.,100.,100.,4.) for t in (end-30*MIN,end)})
        self.assertTrue(self.feed.prepare_bank(end+2*MIN,end))
        self.assertEqual(set(self.feed.anchors["59936",target]),{end-30*MIN,end})
        self.assertEqual(self.tape.repair.call_args.args[:3],("59936",end-30*MIN,end))
        self.assertIsNone(self.feed.deadline)
        self.feed.prepare_bank(end+2*MIN,end)
        self.tape.repair.assert_called_once()

    def test_bank_warmup_timeout_allows_repair_before_buffer(self):
        opening = self.t.replace(hour=9,minute=15)
        end = opening+329*MIN
        self.feed.chains[False] = {(62900,"PE"):("59936",30,"PE","2026-12-29")}
        self.feed.prefix[BANK,opening-timedelta(days=8)] = {end:(62900.,62900.,62900.,62900.,0.)}
        data={t:(100.,100.,100.,100.,4.) for t in (end-30*MIN,end)}
        self.tape.repair=Mock(side_effect=[TimeoutError(),data])
        with patch("src.growth.feed.time.monotonic",return_value=100.) as clock:
            self.feed.prepare_bank(end+2*MIN,end)
            self.assertFalse(self.feed.anchors)
            clock.return_value=191.
            self.feed.prepare_bank(end+3*MIN,end)
            self.assertEqual(self.feed.anchors["59936",opening+359*MIN],data)

    def test_held_retry_reloads_interior_gap(self):
        end=self.t
        r=(300.,300.,300.,300.,1.)
        self.tape.read=Mock(side_effect=[{end:r},{end-MIN:r,end:r}])
        self.assertEqual(len(self.feed.completed("1",end-MIN,end,False)[0]),1)
        self.assertEqual(len(self.feed.completed("1",end-MIN,end,False)[0]),2)

    def test_bank_cold_retry_keeps_finished_strikes(self):
        end = self.t.replace(hour=14,minute=54)
        opening = end.replace(hour=9,minute=15)
        prior = opening.replace(day=18)
        self.feed.prefix[BANK,opening-timedelta(days=8)] = {
            **{prior+i*MIN:(62000.,62000.,62000.,62000.,0.) for i in range(375)},
            **{opening+i*MIN:(62000.,63000.,62000.,62000.+1000*i/339,0.) for i in range(340)}}
        self.feed.chains[False] = {(63000,"CE"):("1",30,"atm","2026-12-29"),
                                   (63100,"CE"):("2",30,"wing","2026-12-29")}
        self.tape.read = Mock(side_effect=[{end:(300.,300.,300.,300.,1.)},HistoryThrottle(),
                                           {end:(200.,200.,200.,200.,1.)}])
        with patch("src.growth.feed.ist_now",return_value=end+MIN):
            with self.assertRaises(HistoryThrottle):
                self.feed.scan(end,"E4")
            self.assertEqual(self.feed.scan(end,"E4")["token"],"2")
        self.assertEqual([c.args[0] for c in self.tape.read.call_args_list],["1","2","2"])

    def test_f1_bypasses_timer_only_when_ready(self):
        from src.growth.hybrid import Futures
        f=Futures.__new__(Futures)
        f.job=None
        f.next_try=0
        f.pool=Mock()
        f.tape=Mock()
        f.tape.f1_ready.return_value=False
        now=self.t.replace(minute=30,second=1)
        state={"f1":{"cursor":None}}
        f.tick(state,now)
        f.pool.submit.assert_not_called()
        f.tape.f1_ready.return_value=True
        f.tick(state,now)
        f.pool.submit.assert_called_once_with(f.cycle,now.date())

    def test_f1_fast_path_requires_both_complete_legs(self):
        self.tape.f1_token="58875"
        self.stream.current_bar=Mock(return_value=(1,1,1,1,65))
        self.stream.lookup=Mock(side_effect=lambda token,a,b: [True] if token==SPOT else None)
        self.assertFalse(self.tape.f1_ready(self.t))
        self.stream.lookup=Mock(return_value=[True])
        self.assertTrue(self.tape.f1_ready(self.t))
        self.stream.lookup.assert_called_with("58875",self.t-5*MIN,self.t-MIN)
        self.stream.current_bar.return_value=None
        self.assertFalse(self.tape.f1_ready(self.t))
        self.api.getCandleData.assert_not_called()

    def test_f1_lagging_history_uses_only_verified_current_open(self):
        params=dict(symboltoken=SPOT,exchange="NSE",fromdate=str(self.t-MIN),todate=str(self.t))
        self.tape.read=Mock(return_value={self.t-MIN:(25000.,25000.,25000.,25000.,0.)})
        with patch("src.growth.tape.ist_now",return_value=self.t+timedelta(seconds=10)):
            with self.assertRaises(ConnectionError):self.tape.f1(params)
            self.stream.current_bar=Mock(return_value=(25002.,25003.,25001.,25002.,0.))
            result=self.tape.f1(params)
            self.assertEqual(result["data"][-1][1],25002.)

    def test_f1_repeat_reuses_only_validated_same_boundary(self):
        params=dict(symboltoken=SPOT,exchange="NSE",fromdate=str(self.t-MIN),todate=str(self.t))
        self.tape.read=Mock(return_value={t:(25000.,25000.,25000.,25000.,0.) for t in (self.t-MIN,self.t)})
        self.tape.f1(params)
        self.tape.f1(params)
        self.assertEqual(self.tape.read.call_count,1)
        self.stream.reset()
        self.tape.f1(params)
        self.assertEqual(self.tape.read.call_count,2)

    def test_f1_holiday_retry_only_requests_missing_session(self):
        self.stream.snap_units=True
        start=datetime(2026,12,24,15,25)
        end=datetime(2026,12,28,9,15)
        bars=list(self.recorded("nifty").values())
        prior={start+i*MIN:r for i,r in enumerate(bars[:5])}
        args=dict(symboltoken=SPOT,exchange="NSE",fromdate=str(start),todate=str(end))
        self.tape.read=Mock(side_effect=[dict(list(prior.items())[:-1]),prior,{}])
        with patch("src.growth.tape.ist_now",return_value=end+timedelta(seconds=9)):
            with self.assertRaisesRegex(ConnectionError,"incomplete F1 interval"):
                self.tape.f1(args)
            with self.assertRaisesRegex(ConnectionError,"missing F1 boundary"):
                self.tape.f1(args)
            self.assertEqual(self.tape.read.call_args.args[1:3],(end,end))
            self.stream.current_bar=Mock(return_value=bars[-1])
            result=self.tape.f1(args)
            self.assertEqual(len(result["data"]),6)
            self.assertEqual(result["data"][-1][1],bars[-1][0])
            self.assertEqual(self.tape.read.call_count,3)
            self.stream.reset()
            self.tape.read=Mock(return_value={})
            with self.assertRaisesRegex(ConnectionError,"incomplete F1 interval"):
                self.tape.f1(args)

    def test_overnight_history_requires_the_previous_close(self):
        start=datetime(2026,12,22,15,28)
        end=datetime(2026,12,23,9,15)
        rows={t:(25000.,25000.,25000.,25000.,0.) for t in (start,end)}
        self.tape.read=Mock(return_value=rows)
        params=dict(symboltoken=SPOT,exchange="NSE",fromdate=str(start),todate=str(end))
        with self.assertRaisesRegex(ConnectionError,"incomplete F1 interval"):
            self.tape.f1(params)
        rows[start+MIN]=rows[start]
        self.assertEqual(len(self.tape.f1(params)["data"]),3)

    def test_f1_repair_missing_interior_minute_cannot_advance(self):
        self.tape.download = Mock(return_value={self.t:(1.,1.,1.,1.,0.)})
        with self.assertRaises(ConnectionError):
            self.tape.f1(dict(symboltoken=SPOT,exchange="NSE",
                              fromdate=str(self.t-2*MIN),todate=str(self.t)))

    def test_subscribe_both_grids_and_keep_held(self):
        now = self.t+timedelta(seconds=5)
        self.tape.watch("58875",65)
        for token,price in ((SPOT,25581.35),(BANK,63239.7)):
            self.stream.observe(token,now,price,0,now,None)
        self.tape.warm_grid({True:{(25600,"CE"):("11",65,"","")},
                             False:{(63200,"PE"):("22",30,"","")}},now)
        self.assertEqual(self.depth.tokens,{"58875","11","22"})
