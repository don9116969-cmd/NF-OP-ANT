import unittest
from datetime import datetime
from unittest.mock import Mock,patch
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
from src import cloud_health as health
from src.scan_report import DETAIL_DAY, expected, report, chunks
from src.data.session_feed import CandleFeed, entry_due
from src.strategies.portfolio_p3_ibs_swing import evaluate_p3_entry


class DecisionReportTests(unittest.TestCase):
    def test_schedule_and_missing(self):
        windows = list(expected(DETAIL_DAY))
        self.assertEqual(len(windows),26)
        for slot,minute in windows:
            self.assertTrue(entry_due(slot,datetime.fromisoformat(DETAIL_DAY+" "+minute)))
        rows = [dict(slot=slot,time=DETAIL_DAY+"T"+minute,reason="No SuperTrend flip")
                for slot,minute in windows[:-1]]
        rows.append(rows[0])
        lines = report(DETAIL_DAY,rows)
        self.assertIn("25/26",lines[0])
        self.assertIn("2 records",lines[1])
        self.assertIn("MISSING",lines[-1])
        self.assertIn("15:00 P2",lines[-1])

    def test_actual_ibs_rejection(self):
        api = Mock()
        feed = CandleFeed(api)
        spot = pd.DataFrame(dict(timestamp=pd.date_range(DETAIL_DAY+" 09:15",periods=345,freq="min"),
                                 open=25000.,high=25100.,low=25000.,close=25025.))
        boundary = datetime.fromisoformat(DETAIL_DAY+" 15:00:03")
        self.assertIsNone(evaluate_p3_entry(feed,spot,boundary.date(),boundary,signal_only=True))
        self.assertIn("IBS 0.250000",feed.spot_reason)
        api.getCandleData.assert_not_called()

    def test_no_trade_telegram_and_close(self):
        with TemporaryDirectory() as tmp, patch.object(health,"DAY",DETAIL_DAY), \
             patch.object(health,"DATA",Path(tmp)),patch.object(health,"telegram") as send, \
             patch.dict(health.os.environ,NFOP_SESSION="afternoon"), \
             patch.object(health,"journal",return_value=([],[],[])):
            rows=[dict(slot="p3",time=DETAIL_DAY+"T15:00",reason="IBS 0.250302"),
                  dict(slot="p2",time=DETAIL_DAY+"T15:00",reason="EMA and open disagree")]
            (Path(tmp)/"paper_scans.jsonl").write_text("\n".join(map(json.dumps,rows)))
            mon=health.FeedMonitor(Mock())
            mon.start_time=datetime.fromisoformat(DETAIL_DAY+" 13:03")
            with patch.object(mon,"sample",return_value="Fresh"):
                mon.tick(datetime.fromisoformat(DETAIL_DAY+" 15:05"))
            message=send.call_args.args[0]
            self.assertIn("IBS 0.250302",message)
            self.assertIn("EMA and open disagree",message)
            self.assertIn("No fills",message)
            self.assertIn("0/26",health.final_report([]))

    def test_split_keeps_every_line(self):
        text="\n".join(f"{i} "+("x"*250) for i in range(26))
        parts=list(chunks(text))
        self.assertTrue(all(len(p)<=3600 for p in parts))
        self.assertEqual("\n".join(parts),text)
