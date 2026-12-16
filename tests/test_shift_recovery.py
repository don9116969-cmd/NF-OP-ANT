"""Session recovery, scanner evidence and Telegram command tests without network access."""
from datetime import datetime, timedelta
import os
import subprocess
import threading
import time
import unittest
from unittest.mock import Mock, patch

from src import cloud_health as health, paper_handoff as hand, paper_watch as watch
from src.notifications import telegram_interactive_bot as tg


class ShiftRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026,12,17,13,7)
        self.enterContext(patch.dict(os.environ, NFOP_SESSION="afternoon",PAPER_LANE="afternoon",
                                    GITHUB_SHA="abc",GITHUB_RUN_ID="102",GITHUB_RUN_ATTEMPT="1",
                                    GITHUB_REPOSITORY="example/test",GITHUB_TOKEN="unused"))
        self.enterContext(patch.object(health,"DAY","2026-12-17"))
        self.enterContext(patch.object(hand,"ist_now",return_value=self.now))
        self.shift = hand.Shift("afternoon")
        self.marker = {"owner":"102-1","slot":"afternoon","day":health.DAY,"previous":"101-1"}
        self.runs = [dict(id=102,run_attempt=1,head_sha="abc",status="in_progress")]

    def test_refresh_retry_bound_and_recovery(self):
        conflict = subprocess.CalledProcessError(1,["git","merge","--ff-only"])
        with patch.object(hand.clock,"sleep"), patch.object(hand,"refresh",side_effect=conflict) as fetch:
            with self.assertRaisesRegex(RuntimeError,"Releasing lane"):
                self.shift.standby(Mock())
            self.assertEqual(fetch.call_count,4)
        with patch.object(hand.clock,"sleep"),patch.object(hand,"refresh",side_effect=[conflict,self.marker]):
            self.assertEqual(self.shift.standby(Mock()),self.marker)

    def test_assignment_alone_cannot_pass(self):
        with patch.object(health,"github",return_value=[]):
            msg,recover = watch.progress("handover",self.marker,self.runs,self.now)
            self.assertTrue(recover)
            self.assertIn("No scanner",msg)

    def test_real_loop_and_poll_required(self):
        monitor = health.FeedMonitor(Mock())
        monitor.start_time = self.now-timedelta(minutes=3)
        runner=monitor.runner=Mock()
        runner.receipt=self.marker
        runner.shift=self.shift
        runner.completed_poll=self.now-timedelta(seconds=50)
        runner.tg_stop=threading.Event()
        runner.tg_stop.last_poll_ok=time.monotonic()
        self.shift.api=Mock()
        with patch.object(health,"orders",return_value=[]):
            monitor.heartbeat(self.now)
            row=self.shift.api.call_args.args[1]
            self.assertEqual(row["state"],"success")
            with patch.object(health,"github",return_value=[row]):
                self.assertFalse(watch.progress("handover",self.marker,self.runs,self.now)[1])
                self.assertTrue(watch.progress("handover",self.marker,self.runs,self.now+timedelta(minutes=3))[1])
                self.assertIn("missing",watch.progress("swings",self.marker,self.runs,self.now)[0])
            runner.tg_stop.last_poll_ok-=60
            monitor.heartbeat(self.now)
            self.assertIn("Telegram polling stale",self.shift.api.call_args.args[1]["description"])
            runner.completed_poll-=timedelta(minutes=4)
            monitor.heartbeat(self.now)
            self.assertIn("scanner stale",self.shift.api.call_args.args[1]["description"])

    def test_premature_close_does_not_send_or_suppress_audit(self):
        with patch.dict(os.environ,GITHUB_EVENT_NAME="schedule",CHECK_TIME="50 10 * * 1-5",CLOSING_REPORT="false"), \
             patch.object(health,"now_ist",return_value=self.now.replace(hour=10,minute=22)), \
             patch.object(health,"day_runs") as runs, patch.object(health,"telegram") as send:
            health.watch()
            runs.assert_not_called()
            send.assert_not_called()
        row=dict(display_title="Paper closing audit",conclusion="success",run_started_at="2026-12-17T04:52:00Z")
        with patch.object(health,"github",return_value={"workflow_runs":[row]}):
            self.assertFalse(health.report_delivered())
            row["run_started_at"]="2026-12-17T10:45:00Z"
            self.assertTrue(health.report_delivered())

    def test_status_button_polls_and_responds(self):
        stop=threading.Event()
        update={"update_id":10,"message":{"text":"📊 Live Status & PnL","chat":{"id":42},"message_id":4}}
        def get(*args,**kwargs):
            stop.set()
            result=Mock(status_code=200)
            result.json.return_value={"ok":True,"result":[update]}
            return result
        with patch.object(tg,"get_telegram_token",return_value="test"),patch.object(tg,"get_or_detect_chat_id",return_value="42"), \
             patch.object(tg,"_maybe_pull_cloud_state"),patch.object(tg,"load_live_active_positions",return_value={}), \
             patch.object(tg.requests,"get",side_effect=get),patch.object(tg,"reply_telegram_message") as send:
            tg.run_telegram_polling_loop(stop_event=stop)
            self.assertGreater(stop.last_poll_ok,0)
            send.assert_called_once()
            self.assertIn("Real orders disabled",send.call_args.args[1])
            self.assertIn("Futures F1 off",send.call_args.args[1])
