import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import pandas as pd

from src.growth import hybrid as live
from src.growth import hybrid as journal
from src.strategies.f1_hybrid import step_hybrid_f1, tighten_stop


class Hybrid165Tests(unittest.TestCase):
    def setUp(self):
        self.contract = dict(symbol="OLD", token="1", lotsize=65, expiry_date="2026-12-29")
        self.t = pd.Timestamp("2026-12-29 10:00")
        dates = pd.date_range(self.t, periods=21, freq="min")
        self.spot = pd.DataFrame(dict(timestamp=dates, open=25000., high=25010.,
                                      low=24990., close=25000.))
        self.fut = self.spot.assign(open=25120., close=25110., low=24000., high=26000.)
        self.pos = dict(hybrid_165=True, entry_time=self.t, entry_p=25100.,
                        symbol="OLD", contract=self.contract, direction="LONG", opt_type="LONG",
                        lots=1, lot_size=65, sl_p=24900., peak_pts=0., spot_entry=25000.,
                        stop_stage="ATR", init_risk=100., be_trigger_p=25200., be_armed=False)

    def step(self, pos, minute, cursor=None, equity=350000):
        return step_hybrid_f1(self.fut, pos, cursor or self.t, None,
                              self.t + pd.Timedelta(minutes=minute), self.contract, self.spot, equity)

    def test_pool_uses_booked_paper_results_only(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "futures_journal.csv"
            with patch.object(journal, "get_futures_journal_path", return_value=path):
                self.assertEqual(journal.futures_paper_equity(), 350000)
                path.write_text("record_type,net_pnl\nforward_paper,7505.29\n"
                                "forward_paper,-777.87\nbacktest,900000\n")
                self.assertEqual(journal.futures_paper_equity(), 356727.42)

    def test_thresholds_both_directions(self):
        for side in (1, -1):
            pos = dict(self.pos, direction="LONG" if side == 1 else "SHORT",
                       sl_p=25000 - 60 * side, init_risk=60.)
            for peak, expected in [(119.95, -60), (120, 15), (164.95, 15), (165, 50),
                                   (349.95, 50), (350, 210), (351.05, 210.65)]:
                pos["peak_pts"] = peak
                tighten_stop(pos)
                self.assertAlmostEqual(pos["sl_p"], 25000 + side * expected)

    def test_spot_only_and_next_open_after_restart(self):
        self.spot.loc[2, "high"] = 25165.
        pos, _, closed, cursor, _ = self.step(self.pos, 10)
        self.assertFalse(closed)
        self.assertEqual(pos["sl_p"], 24900.)
        pos, _, closed, cursor, _ = self.step(pos, 15, cursor)
        self.assertFalse(closed)
        self.assertEqual(pos["sl_p"], 25050.)
        restored = json.loads(json.dumps(pos, default=str))
        self.assertFalse(self.step(restored, 19, cursor)[2])
        result, _, closed, _, _ = self.step(restored, 20, cursor)
        self.assertIsNone(result)
        self.assertEqual(closed[0]["exit_p"], 25119.)
        self.assertEqual(closed[0]["exit_reason"], "Lock +50 spot SL")

    def test_prior_stop_beats_new_peak(self):
        self.spot.loc[3, ["low", "high"]] = [24899., 25400.]
        self.assertEqual(self.step(self.pos, 5)[2][0]["exit_reason"], "ATR spot SL")

    def test_uncapped_short_and_no_future_high(self):
        row = pd.DataFrame([dict(timestamp=self.t, signal=-1, close=25000., atr=30.,
                                 rsi=35., sma_fast=24990., sma_slow=25000.)])
        self.spot.loc[15, "high"] = 27000.
        with patch("src.strategies.f1_hybrid.compute_futures_15m_indicators", return_value=row):
            pos, opened, _, cursor, _ = self.step(None, 15, equity=350000 * 42)
            self.assertEqual(len(opened), 1)
            self.assertEqual(pos["lots"], 42)
            self.assertEqual((pos["entry_p"], pos["spot_entry"], pos["sl_p"]), (25119, 24999, 25060))
            self.assertFalse(self.step(pos, 15, cursor)[1])
            rev, _, closed, _, _ = self.step(self.pos, 15, equity=699500)
            self.assertEqual(closed[0]["exit_reason"], "Reversal Signal")
            self.assertEqual(rev["lots"], 2)

    def test_isolated_margin_blocks_entry_without_blocking_exit(self):
        row = pd.DataFrame([dict(timestamp=self.t, signal=-1, close=25000., atr=30.,
                                 rsi=35., sma_fast=24990., sma_slow=25000.)])
        with patch("src.strategies.f1_hybrid.compute_futures_15m_indicators",return_value=row):
            self.assertIsNone(self.step(None,15,equity=164999.99)[0])
            self.assertEqual(self.step(None,15,equity=165000)[0]["lots"],1)
            pos,opened,closed,cursor,_=self.step(self.pos,15,equity=50000)
            self.assertIsNone(pos)
            self.assertFalse(opened)
            self.assertEqual(len(closed),1)
            self.assertIsNotNone(cursor)

    def test_low_margin_roll_exits_only(self):
        trader=Mock()
        trader.smart_api.ltpData.side_effect=[dict(status=True,data=dict(ltp=p)) for p in (25100,25200)]
        dt=self.t.replace(hour=15)
        with patch.object(live,"get_active_futures_contract",return_value=dict(symbol="NEW",token="2",lotsize=50)), \
             patch.object(live,"sync_futures_candles"),patch.object(live,"send_futures_exit_alert"), \
             patch.object(live,"send_futures_entry_alert") as alert,patch.object(live,"futures_paper_equity",return_value=320000):
            live.Hybrid._roll_f1(trader,dict(self.pos,lots=2),self.contract,dt.date(),dt)
        trader.on_futures_exit.assert_called_once()
        trader.on_futures_entry.assert_not_called()
        alert.assert_not_called()

    def test_missing_data_never_uses_futures_as_spot(self):
        self.spot = self.spot.drop(index=3)
        with self.assertRaisesRegex(ValueError, "missing spot"):
            self.step(self.pos, 5)
        self.spot = self.spot.iloc[:0]
        self.assertEqual(self.step(self.pos, 15)[3], self.t)

    def test_paper_loop_saves_peak_and_exits_once(self):
        trader = live.Hybrid.__new__(live.Hybrid)
        trader.active_positions = {"f1": self.pos}
        trader.smart_api = None
        trader.save_active_positions = Mock()
        trader.on_futures_exit = Mock(side_effect=lambda trade: trader.active_positions.update(f1=None))
        self.spot.loc[2, "high"] = 25165.
        state = dict(last_1m_bar=self.t.isoformat(), active_symbol="OLD")
        with patch.object(live, "load_futures_state", return_value=state), \
             patch.object(live, "save_futures_state"), patch.object(live, "send_futures_exit_alert"), \
             patch.object(live, "futures_paper_equity", return_value=350000):
            for minute in (5, 15, 20, 20):
                now = self.t + pd.Timedelta(minutes=minute)
                trader.process_live_futures_f1(self.fut, now.date(), now, self.contract, self.spot)
                if minute == 5:
                    trader.save_active_positions.assert_called_once()
                    self.assertEqual(trader.active_positions["f1"]["peak_pts"], 165.)
        trader.on_futures_exit.assert_called_once()
        self.assertEqual(state["last_1m_bar"], now.isoformat())

    def test_open_cannot_skip_unprocessed_previous_boundaries(self):
        dates=list(pd.date_range("2026-12-22 15:01",periods=5,freq="min"))+[pd.Timestamp("2026-12-23 09:15")]
        spot=self.spot.iloc[:6].assign(timestamp=dates)
        held=dict(self.pos,entry_time=pd.Timestamp("2026-12-21 10:30"))
        with self.assertRaisesRegex(ValueError,"incomplete prior session"):
            step_hybrid_f1(spot,held,pd.Timestamp("2026-12-22 15:05"),None,dates[-1],self.contract,spot,350000)

    def test_overnight_last_bar_exits_at_next_session_open(self):
        spot = self.spot.iloc[:6].copy()
        spot["timestamp"] = list(pd.date_range("2026-12-29 15:25", periods=5, freq="min")) + [
            pd.Timestamp("2026-12-30 09:15")]
        spot.loc[4, "low"] = 24850.
        fut = spot.assign(open=24700.)
        result, _, closed, _, _ = step_hybrid_f1(
            fut, self.pos, spot.timestamp.iloc[0], None, spot.timestamp.iloc[-1],
            self.contract, spot, 350000)
        self.assertIsNone(result)
        self.assertEqual(closed[0]["exit_p"], 24699.)
        self.assertEqual(closed[0]["exit_time"], "09:15:00")

    def test_primary_roll_requires_fresh_second_leg_inside_window(self):
        start=self.t.replace(hour=15)
        new=dict(symbol="NEW", token="2", lotsize=65, expiry_date="2027-01-25")
        for seconds,quotes,expect in [(9,[25100,25200,25201],True),
                                      (60,[25100],False),(9,[25100,25200,0],False)]:
            with self.subTest(seconds=seconds,quotes=quotes):
                trader=Mock(entries_blocked=False)
                trader.smart_api.ltpData.side_effect=[dict(status=True,data=dict(ltp=p)) for p in quotes]
                dt=start+pd.Timedelta(seconds=seconds)
                with patch.dict(live.os.environ,NFOP_DATA_PROVIDER="UPSTOX"), patch.object(
                    live,"get_active_futures_contract",return_value=new), patch.object(
                    live,"_get_ist_now",return_value=dt), patch.object(live,"sync_futures_candles"), patch.object(
                    live,"send_futures_exit_alert"), patch.object(live,"send_futures_entry_alert"), patch.object(
                    live,"futures_paper_equity",return_value=350000):
                    live.Hybrid._roll_f1(trader,dict(self.pos),self.contract,dt.date(),dt)
                trader.on_futures_exit.assert_called_once()
                self.assertEqual(trader.on_futures_entry.called,expect)
                if expect:
                    rolled=trader.on_futures_entry.call_args.args[0]
                    self.assertEqual(rolled["symbol"],"NEW")
                    self.assertEqual(rolled["entry_p"],25201+live.config.FUTURES_SLIPPAGE_PTS)
                    self.assertEqual(rolled["sl_p"],self.pos["sl_p"])

    def test_roll_keeps_spot_state_and_lots(self):
        trader = Mock()
        trader.smart_api.ltpData.side_effect = [dict(status=True, data=dict(ltp=p)) for p in (25100, 25200)]
        new = dict(symbol="NEW", token="2", lotsize=50)
        dt = self.t.replace(hour=15)
        pos = dict(self.pos, peak_pts=180., sl_p=25050., stop_stage="Lock +50", lots=3)
        with patch.object(live, "get_active_futures_contract", return_value=new), \
             patch.object(live, "sync_futures_candles"), patch.object(live, "send_futures_exit_alert"), \
             patch.object(live, "send_futures_entry_alert"), patch.object(live, "futures_paper_equity", return_value=1050000):
            live.Hybrid._roll_f1(trader, pos, self.contract, dt.date(), dt)
        rolled = trader.on_futures_entry.call_args.args[0]
        for key in ("peak_pts", "sl_p", "stop_stage", "spot_entry", "lots", "init_risk"):
            self.assertEqual(rolled[key], pos[key])
        self.assertEqual((rolled["entry_p"], rolled["lot_size"]), (25201., 50))

    def test_paused_reversal_exits_without_opening(self):
        row=pd.DataFrame([dict(timestamp=self.t,signal=-1,close=25000.,atr=30.,
                               rsi=35.,sma_fast=24990.,sma_slow=25000.)])
        with patch("src.strategies.f1_hybrid.compute_futures_15m_indicators",return_value=row):
            pos,opened,closed,cursor,_=step_hybrid_f1(
                self.fut,self.pos,self.t,None,self.t+pd.Timedelta(minutes=15),
                self.contract,self.spot,350000,allow_entries=False)
        self.assertIsNone(pos)
        self.assertFalse(opened)
        self.assertEqual(closed[0]["exit_reason"],"Reversal Signal")
        self.assertEqual(cursor.minute,15)

    def test_expiry_while_paused_only_exits(self):
        trader=Mock(entries_blocked=True)
        trader.smart_api.ltpData.return_value=dict(status=True,data=dict(ltp=25100))
        dt=self.t.replace(hour=15)
        with patch.object(live,"get_active_futures_contract") as lookup, patch.object(live,"send_futures_exit_alert"):
            live.Hybrid._roll_f1(trader,self.pos,self.contract,dt.date(),dt)
        lookup.assert_not_called()
        trader.on_futures_exit.assert_called_once()
        trader.on_futures_entry.assert_not_called()
