import os
import unittest
from datetime import datetime,timedelta
from unittest.mock import Mock,patch

from live_paper_trader import LivePaperTrader
from src.data.upstox_primary import UpstoxReader
from src.growth.feed import Feed
from src import paper_watch


class Monitoring(unittest.TestCase):
    now=datetime(2026,12,31,13,2)

    def test_silent_afternoon_reaches_publisher(self):
        owner=Mock(broker=None,active_positions={},target_strategy="portfolio")
        owner.shift.slot="afternoon"
        owner._session_cutoff.return_value=self.now.replace(hour=15,minute=30).time()
        owner.nine.publish.side_effect=InterruptedError("entered loop")
        with patch.dict(os.environ,NFOP_SESSION="afternoon"), \
                patch("live_paper_trader.get_ist_now",return_value=self.now), \
                patch("live_paper_trader.send_telegram_alert") as alert:
            with self.assertRaisesRegex(InterruptedError,"entered loop"):
                LivePaperTrader.run_live_loop(owner)
            alert.assert_not_called()

    def test_transient_mark_and_decision_failure(self):
        t=LivePaperTrader.__new__(LivePaperTrader)
        t.health_monitor=Mock()
        t.risk=Mock()
        t.risk.error="Final E risk mark unavailable · stale or future quote"
        t._notify_risk_mark(self.now,False)
        t.health_monitor.warn.assert_not_called()
        t._notify_risk_mark(self.now,True)
        t._notify_risk_mark(self.now+timedelta(minutes=1),False)
        t.health_monitor.warn.assert_called_once_with(t.risk.error)
        t.risk.error=""
        t._notify_risk_mark(self.now+timedelta(minutes=2),False)
        self.assertEqual(t.health_monitor.warn.call_count,2)

    def test_quiet_successful_watch(self):
        with patch.object(paper_watch.health,"day_runs",return_value=[]), \
                patch.object(paper_watch,"inspect",return_value=("running",False)), \
                patch.object(paper_watch,"progress",return_value=("✅ Scanner · 10:19",False)), \
                patch.object(paper_watch,"notify") as send:
            paper_watch.check("morning")
            send.assert_not_called()
            with patch.object(paper_watch,"progress",return_value=("⚠️ missed",False)):
                paper_watch.check("morning")
                send.assert_called_once()

    def test_interior_hole_requires_matching_overlap(self):
        def stamp(i):
            return (self.now+timedelta(minutes=i)).isoformat()+"+05:30"
        bars=[[stamp(i),100,105,99,102,1] for i in range(3)]
        rows=[(stamp(i),(*bars[i][1:],12000)) for i in (0,2)]
        end=self.now+timedelta(minutes=2)
        self.assertTrue(UpstoxReader._verified_extension(rows,bars,self.now,end))
        bars[0][1]=101
        self.assertFalse(UpstoxReader._verified_extension(rows,bars,self.now,end))

    def test_zero_volume_is_not_cached_for_future_repairs(self):
        feed=Feed(Mock(),Mock())
        feed.tape=Mock(stats={"history_hits":0})
        t=self.now-timedelta(minutes=1)
        feed._download=Mock(side_effect=[{t:(100,105,99,102,0)},{t:(100,105,99,102,1)}])
        with patch("src.growth.feed.ist_now",return_value=self.now):
            for expected in (0,1,1):
                result=feed.download("1",t,t,"NFO",None)
                self.assertEqual(result[t][-1],expected)
        self.assertEqual(feed._download.call_count,2)
