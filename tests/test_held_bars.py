"""Regression fixture: Angel One 63990 on 2026-12-22, volumes in broker lots."""
import json
import unittest
from datetime import datetime,timedelta
from unittest.mock import Mock, patch

from src.data.held_bars import HeldBars
from src.data.stream_minutes import StreamMinutes

FIRST=datetime(2026,12,22,9,31)
MIN=timedelta(minutes=1)
BARS=[
    (108.4,112.65,107.35,112.6,792),
    (112.9,114.75,109.55,111.85,528),
    (111.8,117.45,111.45,114.55,723),
    (114.85,115.2,104.3,104.8,437),
    (104.,107.6,97.85,107.6,620)
]


class HeldTests(unittest.TestCase):
    def setUp(self):
        self.stream=StreamMinutes(live=True)
        self.cache=HeldBars(self.stream)
        self.pos=dict(entry_time="2026-12-21 15:00:30",entry_p=82.9,lot_size=65,
                      last_checked_ts="2026-12-22 09:30:00",last_session_day="2026-12-22",
                      entry_order={"filled_qty":65},entry_bar_evaluated=True,contract=dict(token="63990"),
                      sl_p=63.,tp_p=145.08,trail_trigger_pct=.35,trail_floor_pct=.2,
                      trail_giveback_pct=.22,trail_armed=False,peak_p=82.9,hold_days_elapsed=1,
                      max_hold_days=3,expiry_date="2026-12-29",strategy_name="P3",
                      slot_key="p3",opt_type="PE",strike=25350)
        self.rows={FIRST+i*MIN:r for i,r in enumerate(BARS)}

    def test_recovered_high_arms_then_only_completed_low_triggers(self):
        read=Mock(return_value=self.rows)
        t=FIRST+MIN
        self.cache.repair(self.pos,t,read)
        self.assertEqual(read.call_args.args[1:3],(FIRST,FIRST))
        self.assertTrue(self.cache.advance(self.pos,t))
        self.assertTrue(self.pos["trail_armed"])
        self.assertEqual(self.pos["peak_p"],112.65)
        self.assertNotIn("pending_exit",self.pos)
        self.assertFalse(self.stream.closed["63990"])
        t=FIRST+4*MIN
        self.cache.repair(self.pos,t,read)
        self.cache.advance(self.pos,t)
        self.assertEqual(self.pos["peak_p"],117.45)
        self.assertNotIn("pending_exit",self.pos)
        t+=MIN+timedelta(seconds=3)
        self.cache.repair(self.pos,t,read)
        self.cache.advance(self.pos,t)
        pending=self.pos["pending_exit"]
        self.assertEqual(pending["reason"],"Trail Stop Hit")
        self.assertEqual(pending["triggered_at"],"2026-12-22T09:36:03")
        self.assertEqual(pending["candle"],"2026-12-22 09:35:00")
        self.assertIsNone(pending["reference"])
        self.assertNotIn("closed_record",self.pos)

    def test_exchange_repair_retains_verified_minutes_when_other_hole_times_out(self):
        self.pos["entry_time"]="2026-12-22 09:20:00"
        self.cache.exchange_read=Mock(return_value={FIRST:BARS[0]})
        read=Mock(side_effect=TimeoutError)
        with self.assertRaises(TimeoutError):
            self.cache.repair(self.pos,FIRST+2*MIN,read)
        self.assertEqual(read.call_args.args[1:3],(FIRST+MIN,FIRST+MIN))
        self.assertEqual(self.cache.recovered["63990",FIRST][4],792*65)
        self.cache.exchange_read=Mock(return_value={FIRST+MIN:BARS[1]})
        self.assertEqual(self.cache.repair(self.pos,FIRST+2*MIN,read),0)
        self.assertTrue(self.cache.advance(self.pos,FIRST+2*MIN))
        self.assertNotIn("exit_gap_anchor",self.pos)
        self.assertTrue(self.pos["trail_armed"])

    def test_p4_dec31_only_zero_turnover_skips_rest(self):
        left=datetime(2026,12,31,10,17)
        right=left+2*MIN
        token="48016"
        self.stream.closed[token][left]=(72.4,74.85,72.4,74.,325,105885)
        self.stream.closed[token][right]=(74.8,74.8,72.,72.,520,105885)
        self.stream.totals[token].update({left:142220,right:142740})
        read=Mock(return_value={})
        self.assertEqual(self.cache.repair_span(token,65,left,right,read,None),0)
        read.assert_not_called()
        self.assertIsNone(self.cache.rows(token,left,right)[left+MIN])
        self.stream.totals[token][right]+=65
        self.assertEqual(self.cache.repair_span(token,65,left,right,read,None),1)
        read.assert_called_once()

    def test_old_gap_backs_off_but_new_bar_is_not_delayed(self):
        read=Mock(return_value={})
        with patch("src.data.held_bars.monotonic",return_value=100) as clock:
            self.assertEqual(self.cache.repair_span("63990",65,FIRST,FIRST,read,None),1)
            clock.return_value=115
            self.cache.repair_span("63990",65,FIRST,FIRST,read,None)
            clock.return_value=131
            read.return_value={FIRST+MIN:BARS[1]}
            self.assertEqual(self.cache.repair_span("63990",65,FIRST,FIRST+MIN,read,None),1)
            self.assertEqual(read.call_args.args[1:3],(FIRST+MIN,FIRST+MIN))
            self.assertNotIn(("63990",FIRST),self.cache.recovered)
            read.return_value=self.rows
            clock.return_value=146
            self.assertEqual(self.cache.repair_span("63990",65,FIRST,FIRST+MIN,read,None),0)

    def test_opening_timeout_does_not_starve_holes(self):
        read=Mock(side_effect=[TimeoutError,self.rows])
        self.assertEqual(self.cache.repair(self.pos,FIRST+MIN,read),1)
        self.assertIn(("63990",FIRST),self.cache.recovered)

    def test_prior_close_recovery_before_open_across_holiday(self):
        close=datetime(2026,12,24,15,29)
        opening=datetime(2026,12,28,9,15)
        self.pos.update(entry_time="2026-12-24 15:00:30",last_checked_ts=str(close-MIN),
                        last_session_day="2026-12-24",hold_days_elapsed=0)
        read=Mock(return_value={close:BARS[0]})
        self.assertEqual(self.cache.repair(self.pos,opening,read),0)
        self.assertEqual(read.call_args.args[1:3],(close,close))
        self.assertTrue(self.cache.advance(self.pos,opening))
        self.assertTrue(self.pos["trail_armed"])
        self.assertEqual(self.pos["hold_days_elapsed"],0)
        self.assertNotIn("pending_exit",self.pos)
        self.stream.closed["63990"][opening]=(*BARS[-1][:4],40300,474955)
        self.cache.advance(self.pos,opening+MIN)
        self.assertEqual(self.pos["hold_days_elapsed"],1)
        self.assertEqual(self.pos["pending_exit"]["reason"],"Trail Stop Hit")
        self.assertNotIn("closed_record",self.pos)

    def test_late_hole_survives_newer_bar_and_restart(self):
        now=FIRST+5*MIN
        self.stream.closed["63990"][FIRST+4*MIN]=(*BARS[4][:4],40300,474955)
        self.cache.advance(self.pos,now)
        self.assertIn("exit_gap_anchor",self.pos)
        restored=json.loads(json.dumps(self.pos))
        new=HeldBars(self.stream)
        new.repair(restored,now,Mock(return_value=self.rows))
        new.advance(restored,now)
        self.assertEqual(restored["pending_exit"]["reason"],"Trail Stop Hit")
        self.assertNotIn("exit_gap_anchor",restored)

    def test_no_retroactive_stop_on_trigger_bar_or_pre_entry_data(self):
        self.pos["entry_time"]="2026-12-22 09:34:30"
        self.pos["last_checked_ts"]=self.pos["entry_time"]
        self.cache.repair(self.pos,FIRST+5*MIN,Mock(return_value=self.rows))
        self.cache.advance(self.pos,FIRST+5*MIN)
        self.assertFalse(self.pos["trail_armed"])
        self.assertNotIn("pending_exit",self.pos)

    def test_live_recovery_waits_for_new_book_and_preserves_pending_exit(self):
        from live_paper_trader import LivePaperTrader
        from src.paper_execution import PaperBroker
        trader=LivePaperTrader.__new__(LivePaperTrader)
        trader.held_bars=self.cache
        trader.buffered_from={}
        trader.health_monitor=trader.nine=None
        trader.save_active_positions=Mock()
        trader._finish_portfolio_exit=Mock()
        self.pos.update(book="E",symbol="NIFTY29DEC2625350PE",deadline="2026-12-24T15:15:00")
        self.pos["contract"].update(symbol=self.pos["symbol"],lotsize=65)
        now=FIRST+5*MIN
        self.cache.repair(self.pos,now,Mock(return_value=self.rows))
        depth=Mock()
        depth.snapshot.return_value=None
        trader.broker=PaperBroker(depth,lambda:now,Mock())
        with patch("src.paper_execution.audit") as audit:
            self.assertTrue(trader._check_depth_exit("p3",self.pos,now))
            self.assertEqual(audit.call_args.args[0]["trigger_candle"],"2026-12-22 09:35:00")
            self.assertEqual(audit.call_args.args[0]["status"],"REJECTED")
        self.assertIn("pending_exit",self.pos)
        trader._finish_portfolio_exit.assert_not_called()

    def test_opening_stop_does_not_fill_at_historical_low(self):
        from live_paper_trader import LivePaperTrader
        trader=LivePaperTrader.__new__(LivePaperTrader)
        trader.held_bars=self.cache
        trader.buffered_from={}
        trader.health_monitor=trader.nine=None
        trader.save_active_positions=Mock()
        trader.broker=Mock()
        trader.broker.execute.return_value=None
        first=FIRST.replace(minute=15)
        self.cache.opening["63990",first]=(first,60.30,60.30,95.65)
        self.pos.update(sl_p=66.54,deadline="2026-12-24T15:15:00")
        trader._check_depth_exit("p3",self.pos,first+MIN)
        self.assertEqual(self.pos["pending_exit"]["reason"],"SL Hit")
        trader.broker.execute.assert_called_once_with(self.pos,"SELL",None)

    def test_wide_opening_bar_needs_verified_oi(self):
        self.pos["last_checked_ts"]="2026-12-21 15:28:00"
        t=FIRST.replace(minute=15)
        # Supply the previous close separately so only opening OI is missing.
        close=datetime(2026,12,21,15,29)
        read=Mock(return_value={close:BARS[0],t:(80.55,90.15,69.05,70.35,1130)})
        self.assertEqual(self.cache.repair(self.pos,t+MIN,read),1)
        oi=Mock(return_value={"status":True,"data":[dict(time=t.isoformat()+"+05:30",oi=455455)]})
        self.assertEqual(self.cache.repair(self.pos,t+MIN,read,oi),0)
        self.assertEqual(self.cache.recovered["63990",t][-2:],(73450,455455))
