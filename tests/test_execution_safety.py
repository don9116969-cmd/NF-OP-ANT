import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

import pandas as pd

from src.data.held_evidence import HeldEvidence
from src.data.paper_depth import Depth, MarketDepth
from src.data.stream_minutes import StreamMinutes
from src.data.upstox_primary import UpstoxReader
from src.execution_review import execution_review
from src.growth import hybrid
from src.paper_execution import opening_wait, paper_only
from src.reconcile import missing_trade_minutes, concise_report


class Safety(TestCase):
    t=datetime(2026,12,31,9,15,1)
    book=Depth("48014",t,((66.75,65),),((81.35,65),),"WS")

    def test_opening_grace_never_applies_to_emergencies(self):
        for reason in ("Time/Expiry Exit","time","expiry"):
            self.assertTrue(opening_wait(self.t,reason,self.book,66.75,60,0))
            self.assertFalse(opening_wait(self.t.replace(second=5),reason,self.book,66.75,60,0))
            self.assertFalse(opening_wait(self.t,reason,self.book,66.75,67,0))
            self.assertFalse(opening_wait(self.t,reason,self.book,66.75,60,65))
        for reason in ("SL Hit","Trail Stop Hit","stop","TP Hit","P3 capital protection"):
            self.assertFalse(opening_wait(self.t,reason,self.book,66.75,60,0))

    def test_real_orders_cannot_be_enabled(self):
        with patch.dict(os.environ,ALLOW_REAL_ORDERS="1"):
            self.assertRaises(RuntimeError,paper_only)

    def test_held_book_archive_round_trip(self):
        with TemporaryDirectory() as folder:
            path=Path(folder)/"archive"
            evidence=HeldEvidence(path)
            evidence.record("Upstox",self.book,(self.t,81.35,self.t,65,15500))
            evidence.close()
            row=json.loads(path.read_text())
            self.assertEqual(row["bids"],[[66.75,65]])
            self.assertEqual(row["asks"],[[81.35,65]])
            self.assertEqual(row["cumulative"],65)
            self.assertEqual(row["lost"],0)

    def test_opening_independent_read_only_after_seal(self):
        first=self.t.replace(second=0)
        api=UpstoxReader.__new__(UpstoxReader)
        api.now=lambda:self.t
        api.reserve=Mock()
        api.angel_opening={}
        api.opening_bar={"43990":(first,72.75,72.55,95.65)}
        self.assertFalse(api.verify_opening("43990",first))
        api.reserve.candles.assert_not_called()
        api.now=lambda:self.t+timedelta(minutes=1)
        api.reserve.candles.return_value=dict(data=[[first.isoformat(),60.3,95.65,60.3,94,3745]])
        self.assertTrue(api.verify_opening("43990",first))
        self.assertEqual(api.angel_opening["43990"][2],60.3)
        self.assertEqual(api.opening_bar["43990"][2],72.55)

    def test_quiet_does_not_invent_candles(self):
        mid=self.t.replace(second=0)+timedelta(minutes=1)
        for total,expected in ((65,True),(130,False)):
            stream=StreamMinutes(live=True)
            stream.observe("44",self.t,76,65,self.t,12500)
            stream.observe("44",self.t+timedelta(minutes=3),76,total,self.t,12500)
            self.assertEqual(mid in stream.inactive_minutes["44"],expected)
            self.assertNotIn(mid,stream.closed["44"])
        empty=pd.DataFrame(index=pd.DatetimeIndex([]))
        self.assertEqual(len(missing_trade_minutes("44",empty,mid,mid,{"44":{mid.isoformat()}})),0)
        self.assertEqual(len(missing_trade_minutes("44",empty,mid,mid,{"45":{mid.isoformat()}})),1)

    def test_report_keeps_model_and_depth_separate(self):
        row=dict(entry_p="79.5",exit_p="66.75",lot_size="65.0",lots="1.0",charges="57.86",
                 net_pnl="-886.61",entry_depth='{"execution":{"reference":77.3}}',
                 exit_depth='{"execution":{"ask":81.35}}')
        day=str(self.t.date())
        fut=dict(exit_date=day,exit_time="13:30",charges="980.62",net_pnl="-2254.62",
                 quoted_net_pnl="-2592.66")
        lines=execution_review(day,[("p2","PE",None,self.t,row)],[fut])
        report=concise_report("\n".join(["Paper"]+lines))
        for value in ("-3,141.23","-338.04","-143.00","wide exit"):
            self.assertIn(value,report)

    def test_expiry_exit_before_replacement_even_without_ltp(self):
        dt=datetime(2026,12,29,15,0,5)
        old=dict(symbol="OLD",token="1",lotsize=65,expiry_date="2026-12-29")
        new=dict(symbol="NEW",token="2",lotsize=65,expiry_date="2027-01-25")
        pos=dict(hybrid_165=True, entry_time=dt.replace(hour=12), entry_p=25100.,
                 symbol="OLD", contract=old, direction="LONG", opt_type="LONG",lots=1,
                 lot_size=65,sl_p=24900.,peak_pts=0.,spot_entry=25000.,stop_stage="ATR",
                 init_risk=100.,be_trigger_p=25200.,be_armed=False)
        for blocked,qty,expect in ((False,65,True),(False,0,False),(True,65,False)):
            depth=MarketDepth(None,live=True)
            depth.connected.set()
            depth.latest["1"]=Depth("1",dt,((25100,65),),((25101,65),),"WS")
            if qty:
                depth.latest["2"]=Depth("2",dt,((25200,qty),),((25201,qty),),"WS")
            trader=Mock(entries_blocked=blocked,paper_depth=depth)
            with patch.dict(os.environ,NFOP_DATA_PROVIDER="UPSTOX"), patch.object(
                hybrid,"get_active_futures_contract",return_value=new), patch.object(
                hybrid,"_get_ist_now",return_value=dt), patch.object(hybrid,"sync_futures_candles"), patch.object(
                hybrid,"send_futures_exit_alert"), patch.object(hybrid,"send_futures_entry_alert"), patch.object(
                hybrid,"futures_paper_equity",return_value=350000):
                hybrid.Hybrid._roll_f1(trader,dict(pos),old,dt.date(),dt)
            trader.on_futures_exit.assert_called_once()
            self.assertEqual(trader.on_futures_entry.called,expect)
            trader.smart_api.ltpData.assert_not_called()
            if expect:
                rolled=trader.on_futures_entry.call_args.args[0]
                self.assertEqual(rolled["entry_p"],25202.)
                self.assertEqual(rolled["sl_p"],24900.)

    def test_wide_time_exit_retries_with_new_book_but_stop_fills(self):
        from src.paper_execution import PaperBroker
        depth=Mock()
        now=[self.t]
        def wait(seconds):
            now[0]+=timedelta(seconds=seconds)
        depth.snapshot.side_effect=lambda token,after:Depth(token,after,self.book.bids,self.book.asks,"WS")
        broker=PaperBroker(depth,lambda:now[0],wait)
        pos=dict(slot_key="p2",lot_size=65,expiry_date="2027-01-12",symbol="PE",
                 contract=dict(token="48014",symbol="PE"),sl_p=60.42,tp_p=127.2,
                 pending_exit=dict(reason="Time/Expiry Exit",triggered_at=self.t.isoformat()))
        with patch("src.paper_execution.audit"):
            self.assertIsNone(broker.execute(pos,"SELL",None))
            self.assertFalse(broker.used)
            pos["pending_exit"]["reason"]="SL Hit"
            self.assertEqual(broker.execute(pos,"SELL",None)["price"],66.75)
            pos["pending_exit"]["reason"]="Time/Expiry Exit"
            now[0]=self.t.replace(second=5)
            self.assertEqual(broker.execute(pos,"SELL",None)["price"],66.75)

    def test_bank_sealed_window_skips_rest_only_with_complete_data(self):
        from src.growth.feed import Feed
        from collections import Counter
        feed=Feed(Mock(),Mock())
        feed.tape=Mock(stats=Counter())
        reader=feed.tape.depth.depth.upstox
        start=self.t.replace(second=0)
        end=start+timedelta(minutes=4)
        rows={start+timedelta(minutes=i):(357.55,375.2,357.2,373.55,349.) for i in range(5)}
        feed._download=Mock(return_value=rows)
        with patch("src.growth.feed.ist_now",return_value=end+timedelta(minutes=1)):
            reader.sealed.return_value=rows
            self.assertEqual(feed.download("59937",start,end,"NFO",None),rows)
            feed._download.assert_not_called()
            reader.sealed.return_value={start:rows[start]}
            feed.download("59937",start,end,"NFO",None)
            feed._download.assert_called_once()
