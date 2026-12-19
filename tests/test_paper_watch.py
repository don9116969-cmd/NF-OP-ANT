import json
import os
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from src import cloud_health as health, paper_watch as watch
from src.data.paper_depth import MarketDepth, Depth


class WatchTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(health,"DATA",self.folder))
        self.enterContext(patch.object(health,"DAY","2026-12-16"))
        self.enterContext(patch.dict(os.environ,NFOP_SESSION="afternoon"))
        self.send = self.enterContext(patch.object(health,"telegram"))
        self.dispatch = self.enterContext(patch.object(watch,"dispatch"))
        self.marker = dict(day=health.DAY,owner="123-1",slot="morning")
        self.enterContext(patch.object(health,"journal",return_value=([],[],[])))

    def test_closing_ws_evidence_even_without_fills(self):
        events = [dict(spot_status="WS confirmed 7 completed minutes"),
                  dict(spot_status="confirmed on attempt 2"),dict(warning=True)]
        lines = health.stream_evidence(events)
        self.assertIn("WebSocket 1 · REST 1 · unconfirmed/other 1",lines[0])
        self.assertIn("No option grid evidence",lines[1])
        events.append(dict(grid_requests=2,slot="p3",time="2026-12-21T15:00:00",
                           shared_grid=True,ws_rows=4,screened=7,missing=1))
        detail = health.stream_evidence(events)[1]
        self.assertIn("15:00 P3 grid · shared",detail)
        self.assertIn("WS rows 4 · screened 7 · REST requests 2 · missing 1",detail)

    def test_missing_start_and_paused_jobs(self):
        runs = [dict(id=123,run_attempt=1,status="in_progress")]
        with patch.object(health,"day_runs",return_value=runs),patch.object(health,"github",return_value={
            "jobs":[{"steps":[{"name":"Install Dependencies","status":"in_progress"}]}]}):
            watch.check("start")
        self.dispatch.assert_called_once_with("trading_bot.yml",verify_only="false")
        self.assertIn("unconfirmed",self.send.call_args.args[0])

    def test_watch_retry_does_not_repeat_recovery(self):
        self.send.side_effect = [RuntimeError("unconfirmed"), None]
        with patch.object(health,"day_runs",return_value=[]), patch.object(watch.time,"sleep"):
            watch.check("start")
        self.dispatch.assert_called_once_with("trading_bot.yml",verify_only="false")
        self.assertEqual(self.send.call_count,2)
        self.assertEqual(self.send.call_args_list[0],self.send.call_args_list[1])

    def test_watch_reports_permanent_telegram_failure(self):
        self.send.side_effect = RuntimeError("unconfirmed")
        with patch.object(watch.time,"sleep"), self.assertRaises(RuntimeError):
            watch.notify("offline")
        self.assertEqual(self.send.call_count,3)

    def test_shift_checks(self):
        self.assertFalse(watch.inspect("start",{"123-1"},self.marker)[1])
        self.assertTrue(watch.inspect("standby",{"123-1"},self.marker)[1])
        self.assertFalse(watch.inspect("standby",{"123-1","456-1"},self.marker)[1])
        self.assertIn("delayed",watch.inspect("handover",{"123-1","456-1"},self.marker)[0])
        self.marker.update(slot="afternoon",previous="111-1",orders=["a"])
        self.assertIn("Transfer recorded",watch.inspect("handover",{"123-1"},self.marker)[0])
        self.marker["day"]="2026-12-15"
        self.assertTrue(watch.inspect("handover",{"123-1"},self.marker)[1])

    def test_report_even_with_no_runs_and_dedupe(self):
        with patch.object(health,"report_delivered",side_effect=[False,True]),patch.object(health,"day_runs",return_value=[]):
            watch.check("report")
            watch.check("report")
        self.send.assert_called_once()
        msg=self.send.call_args.args[0]
        self.assertIn("0/26",msg)
        self.assertIn("coverage incomplete",msg)
        self.assertIn("15:00 P2",msg)
        self.dispatch.assert_not_called()

    def test_stale_open_contract_despite_fresh_other_books(self):
        now=datetime(2026,12,16,13,4)
        (self.folder/"active_positions.json").write_text(json.dumps(
            dict(p1=dict(symbol="held",contract=dict(token="17")))))
        depth=MarketDepth(Mock())
        depth.connected.set()
        monitor=health.FeedMonitor(depth)
        depth.latest["18"]=Depth("18",now,((80,65),),((81,65),),"WS")
        monitor.check_positions(now)
        monitor.check_positions(now)
        depth.latest["17"]=Depth("17",now,((80,65),),((81,65),),"WS")
        monitor.check_positions(now+timedelta(seconds=1))
        monitor.flush()
        self.assertEqual(self.send.call_count,2)
        self.assertEqual(monitor.stats["held_books"]["P1 held"],{"fresh":1,"samples":3})
        self.assertIn("restored",self.send.call_args.args[0])

    def test_end_alert_even_without_trades(self):
        monitor=health.FeedMonitor(MarketDepth(Mock()))
        monitor.thread=Mock()
        monitor.thread.is_alive.return_value=False
        monitor.finish("ended")
        self.assertIn("0 closed",self.send.call_args.args[0])
        self.assertIn("Real orders disabled",self.send.call_args.args[0])
        self.assertEqual(monitor.stats["outcome"],"ended")

    def test_wrong_date_does_not_launch(self):
        with patch.dict(os.environ,PHASE="start",TARGET_DAY="2026-12-16"), \
             patch.object(health,"now_ist",return_value=datetime(2026,12,17,9,4)):
            with self.assertRaises(RuntimeError):
                watch.main()
        self.dispatch.assert_not_called()
        self.send.assert_not_called()
