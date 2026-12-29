"""Protocol fixtures for Final E. No account access or order submission."""
from datetime import datetime,timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from src.data.live_feed import LiveFeed, SPOT, MIN
from src.data.paper_depth import Depth, MarketDepth
from src.data.real_option_feed import select_real_portfolio_strike
from src.paper_execution import PaperBroker


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory()))
        self.history = self.path/"history.csv"
        self.history.write_text("timestamp,open,high,low,close,volume\n2026-12-17 15:29:00,25000,25010,24990,25000,0\n")
        self.api = Mock()
        for method in ("ltpData","getMarketData","getCandleData","placeOrder"):
            getattr(self.api,method).side_effect = AssertionError(method)
        self.end = datetime(2026,12,18,14,59)
        self.now = self.end+MIN+timedelta(seconds=5)
        self.depth = MarketDepth(self.api,live=True)
        self.depth.connected.set()
        self.feed = LiveFeed(self.depth,self.history,lambda:self.now)
        self.feed.sleep = lambda seconds: None
        self.m = self.depth.minutes

    def tearDown(self):
        self.assertEqual(self.api.mock_calls,[])

    def minute(self,token,price,start,base=0):
        for i in range(-1 if base else 0,61):
            t = start+timedelta(seconds=i)
            vol = 0 if token==SPOT else base+65*(i+1)
            self.m.observe(token,t,price if i<60 else price+10,vol,t,11000 if i<60 else 10)

    def test_repair_only_completed_holes_and_retain_ws(self):
        opening=self.now.replace(hour=9,minute=15,second=0)
        self.now=opening+3*MIN
        self.minute(SPOT,25000,opening+MIN,65)
        get=Mock(return_value={opening:(25000,25001,24999,25000,0),
                               opening+MIN:(1,1,1,1,0),self.now:(1,1,1,1,0)})
        self.feed.repair_spot(get,self.now)
        self.assertEqual(get.call_args.args[1:3],(opening,self.now-MIN))
        self.assertEqual(self.m.signal(SPOT,opening+MIN)[3],25000)
        self.assertIsNone(self.m.signal(SPOT,self.now))
        self.assertIsNone(self.m.signal(SPOT,self.now-MIN))
        self.assertEqual(self.feed.repaired,1)
        get.return_value={self.now-MIN:(25000,24000,24999,25000,0)}
        with self.assertRaises(ValueError):self.feed.repair_spot(get,self.now)
        self.assertIsNone(self.m.signal(SPOT,self.now-MIN))

    def test_gap_recovery_revalidates_handoff(self):
        t=self.now.replace(hour=9,minute=15,second=0)
        self.now=t+2*MIN
        self.minute(SPOT,25000,t+MIN,65)
        self.minute("42",80,t+MIN,65)
        check=self.path/"handover.gz"
        digest=self.feed.export(t.date(),check)
        self.m.closed["42"].clear()
        with self.assertRaisesRegex(ValueError,"Incomplete morning"):
            self.feed.restore(t.date(),digest,check)
        self.feed.history_error="ValueError"
        get=Mock(return_value={t:(25000,25001,24999,25000,0)})
        raw=check.read_bytes()
        check.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError,"checksum"):
            self.feed.repair_spot(get,self.now)
        self.assertTrue(self.feed.history_error)
        self.assertIsNone(self.m.signal("42",t+MIN))
        check.write_bytes(raw)
        self.assertTrue(self.feed.repair_spot(get,self.now))
        self.assertIsNone(self.feed.history_error)
        self.assertEqual(self.m.signal("42",t+MIN)[3],80)

    def test_backup_prioritizes_held_and_promotes(self):
        self.depth.readers[0]=object()
        self.depth.subscribe(["100","101"])
        self.depth.track_open("42")
        self.depth.watch_priority("43")
        self.assertEqual(self.depth.desired(1),{"42","43"})
        self.depth.readers.clear()
        self.assertEqual(self.depth.desired(1),{"42","43","100","101"})

    def test_opening_and_reconnect(self):
        t = self.end.replace(hour=9,minute=15)
        self.minute(SPOT,25000,t)
        self.assertIn(t,self.feed.frame(t+MIN).attrs["confirmed"])
        self.m.reset()
        self.assertEqual(self.m.signal(SPOT,t)[3],25000)
        self.minute(SPOT,25010,t+2*MIN)
        self.assertIsNone(self.m.signal(SPOT,t+2*MIN))
        self.depth.connected.clear()
        self.assertFalse(self.feed.frame(t+MIN).attrs["confirmed"])

    def test_disputed_close_requires_verified_full_session(self):
        t=self.now.replace(hour=9,minute=15,second=0)
        self.now=t+2*MIN
        self.minute(SPOT,25194.55,t+MIN,65)
        check=self.path/"overlap.gz"
        digest=self.feed.export(t.date(),check)
        self.m.closed[SPOT][t+MIN]=(25194.90,25195.,25194.,25194.90,0,None)
        with self.assertRaisesRegex(ValueError,"overlap"):
            self.feed.restore(t.date(),digest,check)
        self.feed.history_error="ValueError"
        rows={t:(25194,25200,25190,25195,0)}
        download=Mock(return_value=rows)
        self.assertFalse(self.feed.repair_spot(download,self.now))
        self.assertTrue(self.feed.history_error)
        rows[t+MIN]=(25195,25200,25190,25194.75,0)
        self.assertTrue(self.feed.repair_spot(download,self.now))
        self.assertEqual(self.m.signal(SPOT,t+MIN)[3],25194.75)
        self.assertIsNone(self.feed.history_error)
        self.assertIsNone(self.feed.pending_history)

    def test_handover(self):
        self.end = self.end.replace(hour=9,minute=15)
        self.now = self.end+MIN+timedelta(seconds=5)
        self.minute(SPOT,25000,self.end,65)
        self.minute("42",80,self.end,65)
        check = self.path/"minutes.gz"
        digest = self.feed.export(self.now.date(),check)
        self.depth.minutes = MarketDepth(self.api,live=True).minutes
        self.m = self.depth.minutes
        with self.assertRaises(ValueError):
            self.feed.restore(self.now.date(),digest,check)
        self.minute(SPOT,25000,self.end,65)
        self.feed.restore(self.now.date(),digest,check)
        self.assertEqual(self.m.signal("42",self.end)[3],80)
        self.assertEqual(self.m.totals["42"][self.end],3965)
        with self.assertRaises(ValueError):
            self.feed.restore(self.now.date(),"bad",check)

    def select(self):
        def contract(day,k,side,expiry_rank):
            return dict(token=str(k),symbol=str(k)+side,lotsize=65,expiry_date=day+timedelta(days=10))
        with patch("src.data.real_option_feed.get_option_contract_by_rank",contract):
            return select_real_portfolio_strike(self.feed,self.end.date(),25600.,self.end,"CE",2,
                    min_prem=25.,max_budget=6000.,target_prem=80.,require_live_contract=True)

    def test_swing_screen_only_proven_inferior_closes(self):
        for k in range(25500,26100,50):
            self.minute(str(k),81 if k==25500 else 160,self.end,65)
        with patch.object(self.depth,"confirmed_close",return_value=84.) as close:
            self.assertEqual(self.select()["strike"],25500)
            self.assertEqual(self.feed.scan["rank_screened"],[26100])
            for price in (79.,80.,None):
                close.return_value=price
                self.assertIsNone(self.select())
                self.assertEqual(self.feed.scan["missing_strikes"],[26100])
            close.return_value=84.
            self.m.rejected.add("26100")
            self.assertIsNone(self.select())

    def test_late_close_proof_avoids_history_on_boundary(self):
        self.now = self.end+MIN
        for k in range(25500,26100,50):
            self.minute(str(k),81 if k==25500 else 160,self.end,65)
        self.feed.grid_repair=Mock(side_effect=AssertionError("unexpected history"))
        def wait(seconds):
            self.now+=timedelta(seconds=seconds)
        self.feed.sleep=wait
        with patch.object(self.depth,"confirmed_close",side_effect=[None,160.]):
            self.assertEqual(self.select()["strike"],25500)
        self.assertLess((self.now-self.end-MIN).total_seconds(),.3)

    def test_scan_subscriptions_capped_without_displacing_exits(self):
        self.depth.readers[0]=object()
        self.depth.track_open("held")
        self.depth.watch_priority("futures")
        self.depth.subscribe(map(str,range(200)))
        self.depth.prepare_scan(["unknown",*map(str,range(200))],"intraday")
        self.assertEqual(len(self.depth.scan_tokens),48)
        for group in ("bank","nifty","swing"):
            self.depth.prepare_scan(map(str,range(200)),group)
        self.assertEqual(len(self.depth.scan_tokens),120)
        self.assertEqual(self.depth.scan_counts["swing"],32)
        self.assertNotIn("unknown",self.depth.desired(1))
        self.assertTrue({"held","futures"}<=self.depth.desired(1))

    def test_cold_warmup_mirrors_both_swing_sides_before_signal(self):
        def contract(day,k,side,expiry_rank):
            return dict(token=f"{expiry_rank}{int(side=='CE')}{k}")
        with patch("src.data.real_option_feed.get_option_contract_by_rank",contract):
            self.feed.warm(self.end.date(),25600,self.end-4*MIN,self.depth)
        self.assertEqual(len(self.depth.scan_tokens),26)
        self.assertIn("2126100",self.depth.scan_tokens)
        self.assertIn("2025100",self.depth.scan_tokens)
        self.assertTrue(self.depth.scan_tokens<=self.depth.tokens)

    def test_missing_strike_wait_budget_is_from_boundary(self):
        self.now=self.end+MIN+timedelta(seconds=2.8)
        def wait(seconds):
            self.now+=timedelta(seconds=seconds)
        self.feed.sleep=wait
        self.assertIsNone(self.select())
        self.assertEqual(self.now,self.end+MIN+timedelta(seconds=3))
        self.assertEqual(self.feed.scan["missing"],13)

    def test_independent_swing_entries_share_only_complete_grid(self):
        self.feed.scan_slot="p3"
        self.minute("26100",81,self.end,65)
        self.assertIsNone(self.select())
        self.feed.scan_slot="p2"
        for k in range(25500,26100,50):
            self.minute(str(k),160,self.end,65)
        self.assertEqual(self.select()["strike"],26100)
        self.assertFalse(self.feed.scan["shared_grid"])
        self.feed.scan_slot="p3"
        self.assertEqual(self.select()["strike"],26100)
        self.feed.scan_slot="p2"
        self.assertEqual(self.select()["strike"],26100)
        self.assertTrue(self.feed.scan["shared_grid"])
        self.assertEqual(self.feed.scan["grid_ms"],0)
        self.feed.scan_slot="p3"
        self.select()
        self.feed.scan_slot="p2"
        self.depth.connected.clear()
        self.assertIsNone(self.select())

    def test_swing_grid_and_timeout(self):
        for k in range(25500,26101,50):
            self.minute(str(k),81 if k==26100 else 160,self.end,65)
        self.assertEqual(self.select()["strike"],26100)
        self.assertEqual(self.feed.scan["screened"],12)
        self.assertEqual(self.feed.scan["grid_requests"],0)
        self.assertEqual(self.feed.scan["ws_rows"],1)
        self.assertEqual(self.depth.signal_oi("26100",self.end),11000)
        self.now = self.now.replace(second=56)
        self.assertIsNone(self.select())

    def test_repair_signal_only_with_exact_oi_and_deadline(self):
        from src.data.grid_repair import GridRepair
        for k in range(25500,26100,50):
            self.minute(str(k),160,self.end,65)
        read = Mock(return_value={self.end:(80,82,79,81,2)})
        self.feed.grid_repair = GridRepair(self.feed,read,None,self.feed.sleep)
        self.assertIsNone(self.select())
        with patch.object(self.depth,"signal_oi",return_value=11000):
            self.assertEqual(self.select()["strike"],26100)
            self.assertEqual(self.feed.scan["repaired_strikes"],[26100])
            self.assertEqual(self.feed.scan["repaired_volume_units"],{"26100":130})
            self.assertEqual(self.feed.scan["sealed_volume_units"],{"26100":None})
            self.assertEqual(self.feed.scan["shared_history_throttles"],0)
            def late(*args):
                self.now = self.now.replace(second=59)
                return read.return_value
            read.side_effect=late
            self.assertIsNone(self.select())

    def test_repair_refuses_partial_vwap(self):
        from src.data.grid_repair import GridRepair
        read=Mock(return_value={self.end:(80,82,79,81,2)})
        repair=GridRepair(self.feed,read,None,self.feed.sleep)
        with patch.object(self.depth,"signal_oi",return_value=11000):
            from time import monotonic
            self.assertEqual(repair.batch({42:dict(token="42",lotsize=65,symbol="TEST")},
                                    [42],self.end.replace(hour=9,minute=15),self.end,
                                    monotonic()+20,25,6000,{}),({},[]))

    def test_grid_retries_only_unresolved_with_exit_service(self):
        from src.data.grid_repair import GridRepair
        from src.data.history_gate import HistoryThrottle
        from time import sleep
        calls=[]
        def download(token,*args):
            calls.append(token)
            if token=="2" and calls.count(token)==1:
                raise HistoryThrottle()
            return {self.end:(80,82,79,81,2)}
        service=Mock(side_effect=lambda s:sleep(.01))
        repair=GridRepair(self.feed,download,None,service)
        contracts={i:dict(token=str(i),lotsize=65,symbol=str(i)) for i in (1,2)}
        with patch.object(self.depth,"signal_oi",return_value=11000):
            rows,_=repair(contracts,[1,2],self.end-MIN,self.end,self.now+MIN,25,6000)
        self.assertEqual(calls,["1","2","2"])
        self.assertEqual(set(rows),{1,2})
        self.assertTrue(service.called)
        self.assertEqual(rows[1][0].at[self.end,"volume"],130)

    def test_sparse_history_requires_same_last_trade_across_boundary(self):
        from src.data.grid_repair import GridRepair
        from time import monotonic
        end=self.end
        before=(end+timedelta(seconds=59),81.,end,130,11000)
        after=(end+MIN,81.,end,130,11000)
        self.depth.boundaries["42"]=(before,after)
        repair=GridRepair(self.feed,Mock(return_value={end:(80,82,79,81,2)}),None,self.feed.sleep)
        args=({42:dict(token="42",lotsize=65,symbol="TEST")},[42],
              end.replace(hour=9,minute=15),end,monotonic()+10,25,6000)
        self.assertIn(42,repair.batch(*args,{})[0])
        self.depth.boundaries["42"]=(before,(end+MIN,81.,end,195,11000))
        self.assertFalse(repair.batch(*args,{})[0])

    def test_full_sealed_history_can_repair_drifting_cumulative_counter(self):
        from src.data.grid_repair import GridRepair
        first=self.end.replace(hour=9,minute=15)
        bars={first+i*MIN:(80,82,79,81,2) for i in range((self.end-first)//MIN+1)}
        self.m.totals["42"][self.end]=42
        repair=GridRepair(self.feed,Mock(return_value=bars),None,self.feed.sleep)
        with patch.object(self.depth,"signal_oi",return_value=11000):
            rows,_=repair({42:dict(token="42",lotsize=65,symbol="TEST")},
                          [42],first,self.end,self.now+MIN,25,6000)
        self.assertEqual(len(rows[42][0]),len(bars))

    def test_missing_grid(self):
        self.minute("26100",81,self.end,65)
        self.assertIsNone(self.select())
        self.assertEqual(self.feed.scan["missing"],12)

    def test_vwap_coverage(self):
        first = self.end.replace(hour=9,minute=15)
        self.minute("42",80,first)
        c = dict(token="42",lotsize=65)
        self.assertEqual(self.feed.bars(c,first,first,self.now+MIN,selection=True).volume.iloc[0],3900)
        self.m.totals["42"][first] += 65
        self.assertIsNone(self.feed.bars(c,first,first,self.now+MIN,selection=True))

    def test_no_snapshot_fallback(self):
        with patch.object(self.depth.condition,"wait_for",return_value=False):
            self.assertIsNone(self.depth.snapshot("42",self.now))
        self.depth.latest["42"] = Depth("42",self.now,((80,65),),((81,65),),"REST")
        self.assertIsNone(self.depth.snapshot("42",self.now,fallback=False))

    @patch("src.paper_execution.audit")
    @patch("src.paper_execution.paused",return_value=False)
    def test_buy_sell_and_deadline(self,paused,audit):
        def advance(seconds):
            self.now += timedelta(seconds=seconds)
            self.depth.latest["42"] = Depth("42",self.now,((80,65),),((80.1,65),),"WS")
        broker = PaperBroker(self.depth,lambda:self.now,advance)
        pos = dict(slot_key="p3",entry_time="2026-12-18 15:00:00",entry_p=80.,signal_time="14:59:00",
                   expiry_date="2026-12-29",symbol="TEST",opt_type="CE",strike=25000,lot_size=65,
                   contract=dict(token="42",lotsize=65,symbol="TEST",exch_seg="NFO"))
        for side in ("BUY","SELL"):
            order = broker.execute(pos,side,80.,free_cash=100000)
            self.assertEqual(order["status"],"FILLED",order)
        # A 120 ms audit consumes part of the 200 ms simulated transit.
        audit.side_effect=lambda order: advance(.12) if order["status"]=="SUBMITTED" else None
        order=broker.execute(pos,"BUY",80.,free_cash=100000)
        self.assertEqual(order["latency_ms"],200)
        self.now = self.end+2*MIN
        self.assertIsNone(broker.execute(pos,"BUY",80.,free_cash=100000))
        self.assertIn("deadline",broker.last_rejection)

    def test_audit_forbidden_during_scans(self):
        with self.assertRaises(ValueError):
            self.feed.audit(self.api,self.now)

    def test_duplicate_reader_loss_and_reconnect(self):
        self.depth.readers.update({0:object(),1:object()})
        accept = self.depth.accept_packet
        self.assertTrue(accept("42",0,1000,b"a"))
        self.assertFalse(accept("42",1,1000,b"a"))
        self.assertFalse(accept("42",0,1000,b"a"))
        self.assertFalse(accept("42",1,999,b"late"))
        self.depth.disconnect(0)
        self.assertTrue(self.depth.connected.is_set())
        self.assertTrue(accept("42",1,1100,b"b"))
        self.assertEqual(self.depth.switches,1)
        self.depth.disconnect(1)
        self.assertFalse(self.depth.connected.is_set())
        self.assertFalse(self.depth.last_packet)
        self.assertFalse(self.depth.backup_window(self.now.replace(hour=13,minute=2)))
        self.assertTrue(self.depth.backup_window(self.now))

    def test_full_subscription_grid(self):
        def contract(day,k,side,expiry_rank):
            return {"token":str(k*100+expiry_rank*10+(side=="CE"))}
        with patch("src.data.real_option_feed.get_option_contract_by_rank",contract):
            self.feed.warm(self.now.date(),0,self.now,self.depth)
            self.assertEqual(len(self.depth.tokens),244)
            self.feed.warm(self.now.date(),25300,self.now,self.depth)
            self.assertGreater(len(self.depth.tokens),244)

    def test_audit_retains_history_on_partial_download(self):
        audit_api = Mock()
        t = self.end.replace(hour=9,minute=15)
        rows = [[(t+i*MIN).isoformat()+"+05:30",25000,25001,24999,25000,0] for i in range(375)]
        audit_api.getCandleData.return_value = dict(status=True,data=rows[:-1])
        after = self.now.replace(minute=31)
        old = self.history.read_bytes()
        with self.assertRaises(ValueError):
            self.feed.audit(audit_api,after)
        self.assertEqual(old,self.history.read_bytes())
        audit_api.getCandleData.return_value["data"] = rows
        self.minute(SPOT,25000,t)
        report = self.feed.audit(audit_api,after)
        self.assertEqual(report["missing"],374)
        self.assertEqual(report["intraday_missing"],373)
        self.assertTrue(report["last_unsealed"])
        self.assertEqual(report["drift"],1)
        self.assertEqual(len(self.history.read_text().splitlines()),377)

    def test_premarket_guard(self):
        self.feed.preflight(self.api,self.now)
        with self.assertRaises(ValueError):
            self.feed.audit(self.api,self.now,historical=(self.now-1440*MIN).date())
        with self.assertRaises(RuntimeError):
            self.feed.getCandleData({})

    def test_p1_p4_option_vwap_uses_completed_bars(self):
        first = self.end.replace(hour=9,minute=15)
        def lookup(day,k,side,expiry_rank):
            return dict(token=str(k),symbol=str(k)+side,lotsize=65,expiry_date=day+timedelta(days=10))
        self.now = first+2*MIN+timedelta(seconds=5)
        for k in range(25300,26351,50):
            price = 80 if k==25600 else 180
            self.minute(str(k),price,first)
            for i in range(61,121):
                t = first+timedelta(seconds=i)
                self.m.observe(str(k),t,price+5,65*(i+1),t,11000)
        with patch("src.data.real_option_feed.get_option_contract_by_rank",lookup):
            for rank,limit,target in ((1,9500,None),(2,6000,85)):
                result = select_real_portfolio_strike(self.feed,first.date(),25600.,first+MIN,"CE",rank,
                        min_prem=65.,max_budget=limit,target_prem=target,
                        require_live_contract=True,require_opt_vwap=True)
                self.assertEqual(result["strike"],25600)
                self.assertEqual(self.feed.scan["grid_requests"],0)

    def test_final_e_login_and_runtime(self):
        import os
        import live_paper_trader as trader
        self.api.generateSession.return_value = dict(status=True,data=dict(jwtToken="fixture",feedToken="fixture"))
        def lookup(day,k,side,expiry_rank):
            return dict(token=str(k*100+expiry_rank*10+(side=="CE")))
        with patch.dict(os.environ,dict(ANGEL_API_KEY="fixture",ANGEL_CLIENT_CODE="fixture",
                        ANGEL_PASSWORD="fixture",ANGEL_TOTP_SECRET="JBSWY3DPEHPK3PXP")), \
                patch.object(trader,"SmartConnect",return_value=self.api), \
                patch.object(trader,"get_ist_now",return_value=self.now), \
                patch.object(trader,"CANDLE_FILE",str(self.history)), \
                patch.object(MarketDepth,"start") as start, \
                patch("src.data.real_option_feed.get_option_contract_by_rank",lookup):
            engine = trader.LivePaperTrader("portfolio")
            engine.enable_final_e()
            self.assertTrue(engine.connect_angel_one())
            start.assert_called_once()
            self.assertIsInstance(engine.feed,LiveFeed)
            self.assertEqual(len(engine.broker.depth.tokens),244)
            self.assertIsNone(engine.broker.depth.fetch)
            self.assertEqual(engine.get_nifty_spot_price(),0.)
            self.assertEqual([call[0] for call in self.api.mock_calls],["generateSession"])
            self.api.reset_mock()

    def test_after_close_option_volume_comparison(self):
        self.minute("42",80,self.end,65)
        self.feed.bars(dict(token="42",lotsize=65),self.end,self.end,self.now+MIN,selection=True)
        api = Mock()
        api.getCandleData.return_value = dict(status=True,data=[[self.end.isoformat(),80,80,80,80,60]])
        report = self.feed.option_audit(api,self.now.replace(minute=31))
        self.assertEqual((report["samples"],report["volume_drift"],report["close_drift"]),(1,0,0))

    def test_binary_snap_packet_uses_pre_boundary_oi(self):
        import struct
        from src.data.paper_depth import IST
        for i in range(-1,61):
            stamp = self.end+timedelta(seconds=i)
            millis = int(stamp.replace(tzinfo=IST).timestamp()*1000)
            data = bytearray(379)
            data[:4] = bytes((3,2))+b"42"
            struct.pack_into("<qq",data,35,millis,8100 if i<60 else 9000)
            struct.pack_into("<q",data,67,(i+2)*65)
            struct.pack_into("<qq",data,123,millis,12000 if i<60 else 0)
            self.m.packet(data,stamp,IST)
        self.assertEqual(self.m.signal("42",self.end),(81,81,81,81,3900,12000))

    def test_late_seal_keeps_servicing_positions(self):
        calls = []
        def service(seconds):
            calls.append(seconds)
            self.now += timedelta(seconds=seconds)
            if len(calls)==3:
                self.minute(SPOT,25000,self.end,65)
        self.feed.await_boundary(self.end+MIN,service)
        self.assertEqual(len(calls),3)
        self.assertIn(self.end,self.feed.frame(self.now).attrs["confirmed"])
        self.assertIn("09:15",self.feed.coverage_issue)
        self.now = self.end+MIN+timedelta(seconds=56)
        self.feed.await_boundary(self.end+MIN,service)
        self.assertEqual(len(calls),3)

    def test_zero_volume_vs_missing_and_retry(self):
        # A valid 13th strike must win after a late seal, never on a partial grid.
        for k in range(25500,26051,50):
            for i in range(-1,61):
                ts = self.end+timedelta(seconds=i)
                self.m.observe(str(k),ts,81,650,self.end-MIN,11000)
        self.assertIsNone(self.select())
        self.assertEqual(self.feed.scan["missing_strikes"],[26100])
        self.assertEqual(len(self.feed.scan["zero_volume_strikes"]),12)
        self.assertIsNone(self.m.signal("25500",self.end))
        self.minute("26100",81,self.end,65)
        self.assertEqual(self.select()["strike"],26100)
        self.depth.connected.clear()
        self.assertIsNone(self.select())

    def test_zero_volume_requires_coverage(self):
        for i in (-1,0,1,55,59,60):
            ts = self.end+timedelta(seconds=i)
            self.m.observe("42",ts,81,650,self.end-MIN,11000)
        self.assertFalse(self.m.inactive("42",self.end))

    def test_backup_can_deliver_short_lived_bid(self):
        self.depth.readers.update({0:object(),1:object()})
        self.assertTrue(self.depth.accept_packet("42",0,1000,b"first"))
        self.assertTrue(self.depth.accept_packet("42",1,1100,b"stop"))
        self.assertFalse(self.depth.accept_packet("42",0,1100,b"stop"))
        self.assertFalse(self.depth.accept_packet("42",0,1050,b"older"))

    def test_bad_overlap_does_not_mutate_live_history(self):
        start = self.end.replace(hour=9,minute=15)
        self.minute(SPOT,25000,start)
        self.minute("42",80,start)
        check = self.path/"minutes.gz"
        digest = self.feed.export(self.now.date(),check)
        self.depth.minutes = MarketDepth(self.api,live=True).minutes
        self.m = self.depth.minutes
        self.minute(SPOT,25000,start)
        with self.assertRaisesRegex(ValueError,"Incomplete morning"):
            self.feed.restore(self.now.date(),digest,check)
        self.assertIsNone(self.m.signal("42",start))
