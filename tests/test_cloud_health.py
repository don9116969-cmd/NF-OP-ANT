"""Read-only cloud monitor checks. All HTTP calls are mocked."""
from datetime import datetime
import json
from io import BytesIO
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from zipfile import ZipFile

from src import cloud_health as h
from src.data.paper_depth import Depth, MarketDepth


class HealthTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.object(h,"DATA",Path(folder)))
        self.enterContext(patch.dict(os.environ,dict(GITHUB_EVENT_NAME="schedule",NFOP_SESSION="morning",
                                                  TELEGRAM_BOT_TOKEN="example",TELEGRAM_CHAT_ID="example")))
        self.now = datetime(2026,12,14,9,20)
        self.enterContext(patch.object(h,"DAY","2026-12-14"))
        self.enterContext(patch.object(h,"now_ist",return_value=self.now))
        self.http = self.enterContext(patch.object(h.requests,"post"))
        self.http.return_value.json.return_value={"ok":True,"result":{"message_id":5,"id":9}}
        (h.DATA/"active_positions.json").write_text("{}")
        (h.DATA/"sent_alerts.json").write_text('{"WAKEUP:2026-12-14":{"message_id":1}}')
        (h.DATA/"trade_journal.csv").write_text("date,record_type,strategy\n")
        self.depth=MarketDepth(Mock())
        self.monitor=h.FeedMonitor(self.depth)

    def test_monday_timing_separates_submission_fill_and_model(self):
        day="2026-12-24"
        p3=dict(side="BUY",status="FILLED",slot="p3",submitted=day+"T15:00:31.759222",
                signal_to_submit_ms=31759,latency_ms=1934,signal_to_fill_ms=33693)
        growth=dict(history=[dict(strategy="E4",entry=day+" 14:55",delay=1.34)],
                    positions={"BN1":dict(strategy="BN1",entry=day+" 15:10",delay=2.5)})
        text=" ".join(h.entry_timing([p3,dict(p3,side="SELL")],dict(growth=growth),
                     [(day+"T09:15:00",day+"T09:15:09.500")],day))
        self.assertEqual(text.count("33.693s"),1)
        for part in ("31.759s","1.934s","1.340s","2.500s","9.500s","no broker fill"):
            self.assertIn(part,text)
        p3.pop("latency_ms")
        self.assertIn("inconsistent",h.entry_timing([p3],{},[],day)[1])
        self.assertIn("No entry",h.entry_timing([],{},[],day)[1])

    def test_opening_evidence_requires_first_boundary(self):
        day="2026-12-28"
        stats=dict(day=day,held_books={"P3 NIFTY":{}},first_books_seen={"P3 NIFTY":day+"T09:15:02"})
        self.assertIn("unverified",h.opening_evidence(stats,None)[-1])
        self.assertIn("unverified",h.opening_evidence(stats,(day+"T09:20:00",day+"T09:20:09"))[-1])
        lines=h.opening_evidence(stats,(day+"T09:15:00",day+"T09:15:10"))
        self.assertIn("09:15:02",lines[0])
        self.assertIn("09:15:10",lines[1])

    def test_backup_report_unique_minutes_and_shift_overlap(self):
        day="2026-12-28"
        first=dict(day=day,minutes=["13:01"],denied=False,blocked=0,matches=8,drift=1,
                   gaps=["1@13:00","2@13:00"],supplied={"1@13:00":"NFO"})
        second=dict(first,minutes=["13:01","13:02"],gaps=["1@13:00","3@13:01"],
                    supplied={"1@13:00":"NFO","3@13:01":"NSE"})
        text=" ".join(h.backup_report([("morning",first),("afternoon",second)],day))
        self.assertIn("2/375",text)
        self.assertIn("gaps 3 · supplied 2",text)
        self.assertIn("not supplied by Upstox 1",text)
        self.assertIn("untested"," ".join(h.backup_report([("morning",dict(first,gaps=[],supplied={}))],day)))
        self.assertIn("Incomplete"," ".join(h.backup_report([("morning",None)],day)))

    def test_prior_fill_comparison_uses_only_same_strategy(self):
        day="2026-12-28"
        (h.DATA/"trade_journal.csv").write_text(
            "strategy,record_type,entry_date,entry_signal_to_fill_ms\n"
            "Portfolio P3: IBS,forward_paper,2026-12-21,30714.0\n"
            "Portfolio P3: IBS,forward_paper,2026-12-28,2500\n")
        p=dict(entry_order=dict(slot="p3",submitted="2026-12-24T15:00:31",signal_to_fill_ms=33693))
        prev=h.previous_delays({},[p],day)
        event=dict(slot="p3",submitted=day+"T15:00:02",side="BUY",status="FILLED",
                   signal_to_submit_ms=2000,latency_ms=500,signal_to_fill_ms=2500)
        text=" ".join(h.entry_timing([event,dict(event,slot="p2")],{},[],day,prev))
        self.assertEqual(text.count("31.193s faster"),1)
        self.assertIn("no prior baseline",text)
        self.assertIn("No same-strategy"," ".join(h.entry_timing([],{},[],day,prev)))

    def test_no_fill_and_no_duplicate(self):
        self.depth.latest["17"]=Depth("17",self.now,((80,65),),((81,65),),"WS")
        self.monitor.tick(self.now)
        self.monitor.tick(self.now)
        self.http.assert_called_once()
        text=self.http.call_args.kwargs["json"]["text"]
        self.assertIn("Fresh NFO books 1",text)
        self.assertIn("Execution unverified",text)
        self.assertIn("No fresh",self.monitor.sample(self.now.replace(second=10)))
        self.assertEqual(self.monitor.stats["fresh"],2)

    def test_guard_and_failed_send(self):
        with patch.dict(os.environ,{"TRADING_MODE":"LIVE"}):
            with self.assertRaises(RuntimeError):
                self.monitor.tick(self.now)
        self.http.assert_not_called()
        self.http.return_value.json.return_value={"ok":False}
        with self.assertRaises(RuntimeError):
            self.monitor.tick(self.now)
        self.assertFalse(self.monitor.sent)

    def test_missing_runner_and_date_limit(self):
        with patch.object(h,"day_runs",return_value=[]),patch.dict(os.environ,CHECK_TIME="50 3 14 12 *"):
            h.watch()
            self.assertIn("No active",self.http.call_args.kwargs["json"]["text"])
            with patch.object(h,"now_ist",return_value=self.now.replace(day=15)):
                h.watch()
                self.assertIsNone(h.start_monitor(self.depth))
        self.http.assert_called_once()

    def test_feed_outage_warning_once(self):
        for i in range(10):
            self.monitor.tick(self.now.replace(hour=10))
        texts=[call.kwargs["json"]["text"] for call in self.http.call_args_list]
        self.assertEqual(sum("six consecutive" in t for t in texts),1)

    def test_manual_check_does_not_send(self):
        with patch.object(h,"day_runs",return_value=[]),patch.dict(os.environ,GITHUB_EVENT_NAME="workflow_dispatch"):
            h.watch()
            self.http.assert_called_once()
            self.assertTrue(self.http.call_args.args[0].endswith("/getChat"))
            self.assertNotIn("text",self.http.call_args.kwargs["json"])

    def test_reconciliation_and_rejections(self):
        order=dict(submitted="2026-12-14T09:20:00",paper=True,order_id="a",status="SUBMITTED")
        rejection=dict(order,status="REJECTED",reason="stale quote")
        self.assertIn("stale quote"," ".join(h.reconcile([order,rejection])))
        fill=dict(order,status="FILLED",side="BUY",symbol="ABC",exchange_time="2026-12-14T09:20:00.200",
                  filled_at="2026-12-14T09:20:00.300",quote_age_ms=100,latency_ms=300,
                  price=81,quantity=65,bid=80,ask=81,filled_qty=65,levels=[[81,65]])
        self.assertIn("Unmatched"," ".join(h.reconcile([order,fill])))
        pos=dict(entry_order=fill,entry_p=81,symbol="ABC",entry_alert_accepted=True)
        (h.DATA/"active_positions.json").write_text(json.dumps({"p1":pos}))
        self.assertNotIn("Review"," ".join(h.reconcile([order,fill])))
        fill["bid"]=82
        self.assertIn("Check fill"," ".join(h.reconcile([order,fill])))

    def test_both_archives(self):
        def fetch(path,binary=False):
            n=1 if "/1/" in path else 2
            if not binary:
                return {
                    "artifacts":[dict(name=f"paper-orders-{n}-1",id=n,expired=False)]}
            buf=BytesIO()
            with ZipFile(buf,"w") as z:
                stats=dict(self.monitor.stats,session="morning" if n==1 else "afternoon",guard=True,samples=5,fresh=4)
                z.writestr("paper_health.json",json.dumps(stats))
            return buf.getvalue()
        with patch.object(h,"github",side_effect=fetch):
            text=h.final_report([dict(id=i,run_attempt=1,conclusion="success") for i in (1,2)])
            self.assertIn("both paper guards verified",text)
            self.assertIn("afternoon · fresh bid/ask 4/5",text)
            self.assertIn("Missing coverage",h.final_report([]))

    def test_final_e_no_trade_report_reaches_telegram_with_all_decisions(self):
        day = "2026-12-21"
        self.enterContext(patch.object(h, "DAY", day))
        scans = [dict(slot=k, book="E", time=f"{day}T{t}:00", reason="No setup " + k + " " + t)
                 for k,t in h.expected(day)]
        self.assertEqual(len(scans), 26)
        runs = [dict(id=i,run_attempt=1,conclusion="success") for i in (1,2)]
        verified = True

        def fetch(path, binary=False):
            i = 1 if "/1/" in path else 2
            if not binary:
                return {"artifacts":[dict(name=f"paper-orders-{i}-1",id=i,expired=False)]}
            buf = BytesIO()
            with ZipFile(buf, "w") as z:
                stats = dict(self.monitor.stats,day=day,session="morning" if i==1 else "afternoon",
                             guard=True,samples=5,fresh=5,last_heartbeat="test")
                if i == 2:
                    stats.update(handoff="Transfer checked",handoff_verified=verified)
                z.writestr("paper_health.json",json.dumps(stats))
                z.writestr("paper_scans.jsonl","\n".join(json.dumps(e) for e in scans
                           if (e["time"][11:16] <= "13:00") == (i==1)))
            return buf.getvalue()

        with patch.object(h,"github",side_effect=fetch):
            h.telegram(h.final_report(runs))
            text = "\n".join(call.kwargs["json"]["text"] for call in self.http.call_args_list)
            self.assertIn("all 26 decisions logged without warnings",text)
            self.assertIn("Final E",text)
            self.assertNotIn("A|B",text)
            for e in scans:
                self.assertIn(e["reason"],text)
            verified = False
            self.assertIn("coverage incomplete or flagged",h.final_report(runs))
            verified = True
            scans.pop()
            self.assertIn("15:00 P2 · MISSING",h.final_report(runs))
