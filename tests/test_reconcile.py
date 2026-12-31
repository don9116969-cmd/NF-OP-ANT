"""Offline checks for after-close paper reconciliation."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch, call
from datetime import datetime
import pandas as pd

from src import reconcile as audit
from src import paper_clock


class DailyTests(unittest.TestCase):
    day="2026-12-22"

    def setUp(self):
        self.grid=pd.date_range(self.day+" 09:15",periods=375,freq="min")
        self.frame=pd.DataFrame(dict(open=100.,high=102.,low=99.,close=101.,volume=1.),
                                index=self.grid.rename("timestamp"))

    def test_reject_gaps_duplicates_invalid_prices(self):
        audit.checked(self.frame,self.day,True)
        for frame in (self.frame.iloc[:-1],pd.concat([self.frame,self.frame.tail(1)]),
                      self.frame.assign(low=103.),self.frame.assign(open=float("nan"))):
            with self.assertRaises(ValueError):audit.checked(frame,self.day,True)

    def test_retry_partial_futures_session_and_redact_errors(self):
        feed=audit.History(Mock(),self.day)
        with patch.object(feed,"candles",side_effect=[self.frame.iloc[:-1],self.frame]):
            self.assertTrue(feed.complete_session("123","NFO").equals(self.frame))
        self.assertEqual(audit.diagnosis(ValueError("session gap")),"session gap")
        self.assertEqual(audit.diagnosis(ValueError("private data")),"ValueError")

    def test_zero_volume_evidence_only_on_matching_decision(self):
        feed=audit.History(Mock(),self.day)
        at=self.grid[160]
        row=dict(time=at.isoformat(),signal=(at-audit.MIN).isoformat(),book="E",
                 slot="p4",direction="PE",screened_strikes=[24950],zero_volume_strikes=[24950])
        feed.use_scan([row],"p4",at)
        feed.frames["1"]=self.frame.drop(at-audit.MIN)
        with patch("src.missed_scans.get_option_contract_by_rank",return_value={"token":"1"}):
            args=(at.date(),[24950],"PE",2,self.grid[0],at-audit.MIN)
            self.assertEqual(feed.chain(*args),{})
            feed.use_scan([row],"p4",at+audit.MIN)
            with self.assertRaises(ValueError):feed.chain(*args)

    def test_occupied_check_accepts_poll_jitter_only_with_open_ledger(self):
        from src.verify_scan import occupied
        t=pd.Timestamp(self.day+" 11:25")
        scans=[dict(book="E",time=self.day+"T11:25:00.204581",slot="p4",
                    reason="Managing existing position")]
        records=[("p4","PE",t-audit.MIN,t+audit.MIN,{})]
        self.assertTrue(occupied(records,scans,"p4",t))
        self.assertFalse(occupied([],scans,"p4",t))
        self.assertFalse(occupied(records,scans,"p4",t+audit.MIN))
        scans[0]["warning"]=True
        self.assertFalse(occupied(records,scans,"p4",t))

    def test_p2_pause_and_independent_entry(self):
        t=pd.Timestamp(self.day+" 15:00")
        self.assertFalse(audit.entry_guard([("p3","PUT",t,None,{})],"p2",t))
        for slot in ("p2","p3"):
            opened,closed=t-pd.Timedelta(days=1),t-pd.Timedelta(hours=1)
            guard=audit.entry_guard([(slot,"PUT",opened,closed,{})],"p2",t)
            self.assertIn("Filtered",audit.compare_entry("PE","",guard))
        self.assertFalse(audit.entry_guard([("p3","PUT",t-pd.Timedelta(days=1),t+audit.MIN,{})],"p2",t))
        self.assertIn("missed entry",audit.compare_entry("CE","","no setup"))
        self.assertIn("differs",audit.compare_entry("CE","PE","Filled"))

    def test_all_windows_and_no_future_data(self):
        feed=Mock(day=self.day)
        replay=Mock()
        replay._scan.return_value=None
        def evaluate(api,frame,day,at,**kw):
            if frame.timestamp.max()>=at:raise ValueError
        lines=[]
        with patch.dict(audit.EVALUATE,{k:evaluate for k in audit.EVALUATE}):
            audit.entries(feed,replay,self.frame.reset_index(),[],[],{},lines)
        self.assertEqual(len(lines),39)
        self.assertFalse(any("Unverified" in line for line in lines))
        self.assertEqual(replay._scan.call_count,13)
        self.assertEqual([c.args[1] for c in replay._scan.call_args_list][-3:],["E4","BN1","Buffer"])

    def test_identity_keeps_side_and_entry_time_when_only_price_differs(self):
        p=dict(symbol="TEST",direction="SHORT",entry_p=105,lots=1,lot_size=65,entry_time=self.grid[0])
        other=dict(p,entry_p=109)
        self.assertNotEqual(audit.identity(p),audit.identity(other))
        self.assertEqual(audit.identity(p,ignore_price=True),audit.identity(other,ignore_price=True))
        other["direction"]="LONG"
        self.assertNotEqual(audit.identity(p,ignore_price=True),audit.identity(other,ignore_price=True))

    def test_missing_minute_only_excused_by_matching_same_day_volume(self):
        import gzip
        path=Path(self.enterContext(TemporaryDirectory()))
        bars=self.frame.iloc[[0,2]]
        with patch.object(audit,"DATA",path):
            for delta in (0,65):
                rows=[[self.grid[i].isoformat(),100,102,99,101,65,12000,total]
                      for i,total in [(0,65),(2,130+delta)]]
                raw=json.dumps([self.day,{"42":rows},[]]).encode()
                (path/"final_e_minutes.json.gz").write_bytes(gzip.compress(raw))
                gaps=audit.missing_trade_minutes("42",bars,self.grid[0],self.grid[2])
                self.assertEqual(len(gaps),int(delta>0))
                self.assertEqual(len(audit.missing_trade_minutes("43",bars,self.grid[0],self.grid[2])),1)

    def test_trail_starts_on_next_bar_and_stop_first(self):
        p=dict(deadline=self.day+" 15:15",sl_p=76,tp_p=175,entry_p=100,peak_p=100,
               trail_trigger_pct=.35,trail_floor_pct=.2,trail_giveback_pct=.22)
        bars=self.frame.head(2).copy()
        bars.loc[self.grid[0],"high"]=140
        self.assertEqual(audit.exit_trigger("p3",p,bars,{}),(self.grid[1],"trail"))
        bars.loc[self.grid[0],["high","low"]]=[190,70]
        self.assertEqual(audit.exit_trigger("p1",dict(p,trail_armed=False),bars,{}),(self.grid[0],"stop"))

    def test_growth_time_and_stop(self):
        for slot in ("BN1","Buffer","E4","NIFTY"):
            p=dict(strategy=slot,stop=99,state="stop",target=150,entry=self.day+" 09:15",
                   pending="",expiry="2026-12-29")
            self.assertEqual(audit.exit_trigger(slot,p,self.frame,{}),(self.grid[0],"stop"))
        p.update(strategy="Buffer",entry="2026-12-21 15:15")
        self.assertEqual(audit.exit_trigger("Buffer",p,self.frame.iloc[30:],{})[1],"pending/time")

    def test_no_commit_on_f1_discrepancy_and_safe_repair(self):
        folder=Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(audit,"DATA",folder))
        prev="2026-12-21T15:25:00"
        state=dict(last_1m_bar=prev,last_15m_bar="2026-12-21T15:00:00",
                   active_symbol="TEST",active_token="1",expiry_date="2026-12-29")
        for name,value in (("futures_state.json",state),("hybrid_position.json",{}),
                           ("growth.json",dict(f1=dict(position=None,balance=350000,cursor=prev)))):
            (folder/name).write_text(json.dumps(value))
        (folder/"futures_journal.csv").write_text("record_type,entry_date\n")
        old=self.frame.iloc[-5:].copy()
        old.index=old.index-pd.Timedelta(days=1)
        for name in audit.SYNC[:2]:old.to_csv(folder/name)
        feed=Mock(day=self.day)
        feed.candles.return_value=self.frame
        def snapshot(*args):return (folder/args[-1].split("/")[-1]).read_bytes()
        self.enterContext(patch.object(audit,"git",side_effect=snapshot))
        self.enterContext(patch("src.data.real_option_feed.get_active_futures_contract",
                                return_value=dict(symbol="TEST",token="1",lotsize=65)))
        self.enterContext(patch("src.strategies.f1_hybrid.compute_futures_15m_indicators",
                                return_value=pd.DataFrame(dict(timestamp=self.grid[::15],signal=0))))
        recorded=dict(entry_date=self.day,entry_time="09:15:00",symbol="TEST",direction="LONG",lots=1,entry_p=100)
        with patch.object(audit,"journal",return_value=[recorded]):
            lines=[]
            audit.f1(feed,"old",lines,True)
            self.assertIn("mismatch",lines[-1])
            self.assertEqual(audit.read("futures_state.json"),state)
        audit.f1(feed,"old",[],True)
        self.assertEqual(audit.read("futures_state.json")["last_1m_bar"],self.day+"T15:25:00")
        self.assertEqual(audit.read("hybrid_position.json"),{})

    def test_clock_backup_independent_of_health_failure(self):
        now=datetime(2026,12,22,16,15)
        with patch.object(paper_clock,"now",return_value=now),patch.object(
                paper_clock,"dispatch",side_effect=[RuntimeError(),None]) as dispatch:
            with self.assertRaises(RuntimeError):paper_clock.run("close",now.date(),"next")
            self.assertEqual(dispatch.call_args_list[-1],call("reconcile.yml"))
