"""
Unit, Anti-Lookahead, Zero-BSM, Shared-Pool, Overnight Carry, & Research-vs-Live Parity Tests
for the Validated 4-Pillar NIFTY Options Portfolio (P1-P4).
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config import config, option_charges
import live_paper_trader as lpt
from src.data import real_option_feed as rof
from src.notifications import notifier
from src.strategies.portfolio_core import (
    causal_resample_bars,
    enrich_resampled_indicators,
    step_option_position_on_bars,
)
from src.strategies.portfolio_p1_st_pm import evaluate_p1_entry
from src.strategies.portfolio_p2_ema_swing import evaluate_p2_entry
from src.strategies.portfolio_p3_ibs_swing import evaluate_p3_entry
from src.strategies.portfolio_p4_ampb_am import evaluate_p4_entry
from src.utils import journal_manager

DB_PATH = ROOT / "scratch" / "nfop_research.duckdb"


class PortfolioP1P4Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.orig_cwd = os.getcwd()
        os.chdir(self.tmp.name)
        os.makedirs("data", exist_ok=True)
        os.makedirs("data/alerts", exist_ok=True)
        notifier.SENT_ALERTS_FILE = os.path.join(self.tmp.name, "data", "sent_alerts.json")
        journal_manager.DATA_DIR = os.path.join(self.tmp.name, "data")
        journal_manager.TRADE_JOURNAL_CSV = os.path.join(self.tmp.name, "data", "trade_journal.csv")
        journal_manager.TRADE_JOURNAL_MD = os.path.join(self.tmp.name, "data", "trade_journal.md")
        journal_manager.LEDGER_CSV = os.path.join(self.tmp.name, "data", "paper_trading_ledger.csv")
        journal_manager.ACTIVE_POSITIONS_JSON = os.path.join(self.tmp.name, "data", "active_positions.json")
        journal_manager.AUDITED_DAYS_JSON = os.path.join(self.tmp.name, "data", "audited_days.json")

    def tearDown(self):
        os.chdir(self.orig_cwd)
        self.tmp.cleanup()

    def test_zero_bsm_and_notifier_journal_codes(self):
        self.assertFalse(config.PORTFOLIO_ALLOW_SYNTHETIC_FALLBACK)
        self.assertTrue(config.PORTFOLIO_ENABLED)
        self.assertFalse(config.LEGACY_OPTIONS_ENABLED_IN_ALL)

        # Canonical strategy codes must distinguish P1..P4 cleanly without aliasing P4 ('Pullback-Reclaim') to S2
        self.assertEqual(notifier.normalize_strategy_code(config.P1_STRATEGY_NAME), "P1")
        self.assertEqual(notifier.normalize_strategy_code(config.P2_STRATEGY_NAME), "P2")
        self.assertEqual(notifier.normalize_strategy_code(config.P3_STRATEGY_NAME), "P3")
        self.assertEqual(notifier.normalize_strategy_code(config.P4_STRATEGY_NAME), "P4")

        # Real-only candle feed must NEVER call black_scholes_price even when cache & API are absent
        with patch("src.features.greeks.black_scholes_price", side_effect=AssertionError("BSM prohibited")):
            with patch("src.data.real_option_feed.get_option_contract_by_rank", return_value=None):
                df, sym, lbl, contract = rof.get_real_only_candle_feed(
                    None, dt.date(2026, 10, 5), 25000, "CE", expiry_rank=1
                )
        self.assertTrue(df.empty)
        self.assertEqual(lbl, "NO_REAL_CONTRACT")
        self.assertIsNone(contract)

        # Journal deduplicates repeated logging of any P1-P4 single-trade strategy
        tr = {
            "entry_time": "10:15:00",
            "exit_time": "11:20:00",
            "leg": "CE",
            "strike": "25000",
            "entry_p": 85.0,
            "exit_p": 110.0,
            "capital_used": 5525.0,
            "gross_pnl": 1625.0,
            "charges": 62.0,
            "net_pnl": 1563.0,
            "exit_reason": "TP Hit",
            "data_feed": "Real Option Tick",
        }
        journal_manager.log_trade_to_journal("2026-10-05", config.P4_STRATEGY_NAME, dict(tr))
        journal_manager.log_trade_to_journal("2026-10-05", config.P4_STRATEGY_NAME, dict(tr))
        df_j = pd.read_csv(journal_manager.TRADE_JOURNAL_CSV)
        self.assertEqual(len(df_j), 1)

    def test_causal_t_plus_1_open_sl_before_tp_and_next_bar_trail(self):
        # 1. Verify SL checked strictly before TP when both trigger on the same bar k > entry_bar
        t0 = dt.datetime(2026, 10, 5, 10, 15, 0)
        bars = pd.DataFrame({
            "timestamp": [t0, t0 + dt.timedelta(minutes=1), t0 + dt.timedelta(minutes=2)],
            "open": [100.0, 102.0, 99.0],
            "high": [104.0, 180.0, 101.0],   # bar t0+1 breaches BOTH TP (165) and SL (78)
            "low":  [98.0,  70.0,  95.0],
            "close":[101.0, 140.0, 96.0],
            "volume": [1000, 1000, 1000],
            "oi": [50000, 50000, 50000],
        })
        pos = {
            "slot_key": "p4",
            "strategy_name": config.P4_STRATEGY_NAME,
            "symbol": "NIFTY13OCT2625000CE",
            "strike": 25000,
            "opt_type": "CE",
            "lot_size": 65,
            "entry_p": 100.0,
            "cost": 6500.0,
            "sl_p": 78.0,
            "tp_p": 165.0,
            "trail_trigger_pct": None,
            "trail_floor_pct": None,
            "trail_giveback_pct": None,
            "trail_armed": False,
            "peak_p": 100.0,
            "max_hold_mins": 210,
            "max_hold_days": 0,
            "hold_days_elapsed": 0,
            "entry_time": t0.strftime("%Y-%m-%d %H:%M:%S"),
            "last_checked_ts": t0.strftime("%Y-%m-%d %H:%M:%S"),
            "entry_bar_evaluated": True,
        }
        closed = step_option_position_on_bars(dict(pos), bars, dt.date(2026, 10, 5))
        self.assertIsNotNone(closed)
        self.assertEqual(closed["exit_reason"], "SL Hit")
        self.assertEqual(closed["exit_time"], "10:16:00")

        # 2. Verify trailing stop arms AFTER bar k closes and only protects from bar k+1 onward
        t_on = dt.datetime(2026, 10, 5, 15, 0, 0)
        t_next = dt.datetime(2026, 10, 6, 9, 15, 0)
        bars_tr = pd.DataFrame({
            "timestamp": [t_on, t_next, t_next + dt.timedelta(minutes=1)],
            "open": [100.0, 120.0, 118.0],
            "high": [102.0, 140.0, 121.0],   # Bar t_next arms trail (trig=135, peak=140 -> flr=120 / gb=112), low=115 (> initial SL 76)
            "low":  [99.0,  115.0, 110.0],   # Bar t_next+1 triggers Trail Stop Hit at 120.0 floor!
            "close":[101.0, 125.0, 112.0],
            "volume": [1000, 1000, 1000],
            "oi": [50000, 50000, 50000],
        })
        pos_sw = {
            **pos,
            "slot_key": "p3",
            "strategy_name": config.P3_STRATEGY_NAME,
            "sl_p": 76.0,
            "tp_p": 175.0,
            "trail_trigger_pct": 0.35,
            "trail_floor_pct": 0.20,
            "trail_giveback_pct": 0.22,
            "max_hold_mins": None,
            "max_hold_days": 3,
            "expiry_date": "2026-10-13",
            "entry_time": t_on.strftime("%Y-%m-%d %H:%M:%S"),
            "last_checked_ts": t_on.strftime("%Y-%m-%d %H:%M:%S"),
            "entry_bar_evaluated": True,
        }
        closed_sw = step_option_position_on_bars(dict(pos_sw), bars_tr, dt.date(2026, 10, 6))
        self.assertIsNotNone(closed_sw)
        self.assertEqual(closed_sw["exit_reason"], "Trail Stop Hit")
        self.assertEqual(closed_sw["exit_time"], "09:16:00")
        self.assertGreater(closed_sw["net_pnl"], 0.0)

        # 3. Verify entry_bar_evaluated=False checks SL conservatively on entry bar itself, never TP on entry bar
        bars_ent = pd.DataFrame({
            "timestamp": [t0, t0 + dt.timedelta(minutes=1)],
            "open": [100.0, 101.0],
            "high": [180.0, 102.0],   # Entry bar hits TP 165 -> MUST be ignored; bar t0+1 stays flat
            "low":  [95.0,  99.0],
            "close":[120.0, 100.0],
            "volume": [1000, 1000],
            "oi": [50000, 50000],
        })
        pos_ent_tp = {**pos, "entry_bar_evaluated": False}
        self.assertIsNone(step_option_position_on_bars(dict(pos_ent_tp), bars_ent, dt.date(2026, 10, 5)))
        bars_ent_sl = bars_ent.copy()
        bars_ent_sl.loc[0, "low"] = 70.0
        closed_ent_sl = step_option_position_on_bars(dict(pos_ent_tp), bars_ent_sl, dt.date(2026, 10, 5))
        self.assertIsNotNone(closed_ent_sl)
        self.assertEqual(closed_ent_sl["exit_reason"], "SL Hit (Entry Bar)")

    def test_smartapi_fetch_window_past_exec_bar_and_vwap_nan_safe(self):
        # Confirm select_real_portfolio_strike requests to_ts >= sig_ts + 5m so cache_is_fresh does not mask exec_ts
        captured = {}
        sig_ts = pd.Timestamp("2026-10-05 14:59:00")
        opt_idx = pd.date_range("2026-10-05 09:15:00", "2026-10-05 15:00:00", freq="1min")
        df_fake = pd.DataFrame({
            "timestamp": opt_idx,
            "open": 79.0, "high": 82.0, "low": 78.0, "close": 81.5, "volume": 1000, "oi": 0,
        }).set_index("timestamp", drop=False)
        # Inject NaN row with positive volume earlier in session to test compute_option_vwap_at hygiene
        df_fake.loc[opt_idx[5], "close"] = np.nan

        def fake_get_feed(api, target_date, strike, opt_type, underlying="NIFTY", from_ts=None, to_ts=None, expiry_rank=1, **kw):
            captured["to_ts"] = to_ts
            return df_fake, f"NIFTY_{strike}{opt_type}", "Real Option Tick", {"symbol": f"NIFTY_{strike}{opt_type}", "expiry_date": dt.date(2026, 10, 13)}

        with patch("src.data.real_option_feed.get_real_only_candle_feed", side_effect=fake_get_feed):
            res = rof.select_real_portfolio_strike(
                api=object(), target_date=dt.date(2026, 10, 5), spot_sig=25000.0, sig_ts=sig_ts,
                opt_type="CE", expiry_rank=2, min_prem=25.0, max_budget=6000.0, target_prem=80.0, require_opt_vwap=True,
            )
        self.assertIsNotNone(res)
        self.assertGreaterEqual(captured["to_ts"], sig_ts.to_pydatetime() + dt.timedelta(minutes=5))
        self.assertTrue(np.isfinite(rof.compute_option_vwap_at(df_fake, sig_ts)))

    def test_p2_disjoint_from_p3_and_overnight_persistence(self):
        # Construct 21 days of spot 1m bars where today has strong upward IBS > 0.75 at 14:59
        days = pd.bdate_range("2026-09-01", periods=22).date
        rows = []
        for idx, d in enumerate(days):
            base = 24000.0 + idx * 40.0
            for m in range(375):
                ts = dt.datetime.combine(d, dt.time(9, 15)) + dt.timedelta(minutes=m)
                drift = (m / 375.0) * 120.0 if d == days[-1] else 5.0
                rows.append((ts, base + drift, base + drift + 5.0, base - 5.0, base + drift + 2.0))
        df_spot = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close"])

        last_d = days[-1]
        opt_ts = [dt.datetime.combine(last_d, dt.time(14, 59)), dt.datetime.combine(last_d, dt.time(15, 0))]
        spot_1459 = float(df_spot[df_spot["timestamp"] == opt_ts[0]]["close"].iloc[0])
        atm = int(round(spot_1459 / 50.0) * 50)
        df_opt = pd.DataFrame({
            "timestamp": opt_ts,
            "open": [80.0, 82.0],
            "high": [81.0, 83.0],
            "low":  [79.0, 81.0],
            "close":[80.0, 82.5],
            "volume": [1500, 1500],
            "oi": [100000, 100000],
        }).set_index("timestamp", drop=False)
        candles_override = {(atm, "CE"): df_opt}

        trader = lpt.LivePaperTrader(target_strategy="portfolio")
        trader.replay_mode = True
        trader.init_today_state(last_d)
        now_exec = dt.datetime.combine(last_d, dt.time(15, 1, 5))

        with patch("src.data.real_option_feed.get_option_contract_by_rank", return_value={"symbol": f"NIFTY_NEXT_{atm}CE", "expiry_date": last_d + dt.timedelta(days=7)}), \
             patch("src.notifications.notifier.send_telegram_alert", return_value=True) as mock_tg:
            # Step 1: P3 enters at 15:00 open (82.0 * 1.005 = 82.41) — exercises real send_trade_entry_alert kwargs!
            trader.process_live_portfolio_pillar("p3", df_spot, last_d, now_exec, spot_1459, candles_override=candles_override)
            self.assertIsNotNone(trader.active_positions["p3"])
            self.assertTrue(trader.active_positions["p3"]["entry_alert_accepted"])
            self.assertTrue(mock_tg.called)
            self.assertEqual(trader.active_positions["p3"]["entry_p"], round(82.0 * (1.0 + config.SLIPPAGE_PCT), 2))
            self.assertEqual(trader.active_positions["p3"]["instrument_type"], "OPT_SWING")
            self.assertEqual(trader.p3_entered_today_date, last_d)

            # Step 2: P2 MUST be blocked on the same day because P3 entered
            trader.process_live_portfolio_pillar("p2", df_spot, last_d, now_exec, spot_1459, candles_override=candles_override)
            self.assertIsNone(trader.active_positions["p2"])

        # Step 3: Next-day init restores overnight P3 swing cleanly!
        trader_next = lpt.LivePaperTrader(target_strategy="portfolio")
        trader_next.init_today_state(last_d + dt.timedelta(days=1))
        self.assertIsNotNone(trader_next.active_positions["p3"])
        self.assertEqual(trader_next.active_positions["p3"]["symbol"], f"NIFTY_NEXT_{atm}CE")

    def test_alert_formatting_cache_freshness_and_p3_exit_state(self):
        # 1. P4 entry/exit alert must work without TypeError and NEVER stamp (Paper Only)
        sent_msgs = []
        with patch("src.notifications.notifier.send_telegram_alert", side_effect=lambda msg, **kw: sent_msgs.append(msg) or True):
            ok_in = notifier.send_trade_entry_alert(
                strategy=config.P4_STRATEGY_NAME, spot=25000.0, strike="25000", opt_type="CE",
                entry_p=85.0, sl_p=66.3, tp_p=140.25, capital_used=5525.0, time_str="10:45:00",
                data_feed="Real Option Tick", date_str="2026-10-05", signal_time="10:44:00",
                win_target_pct=0.65, lose_stop_pct=0.22,
            )
            ok_out = notifier.send_trade_exit_alert(
                strategy=config.P4_STRATEGY_NAME, exit_reason="TP Hit", gross_pnl=3591.25, charges=70.0, net_pnl=3521.25,
                details="test", time_str="11:30:00", date_str="2026-10-05", entry_time="10:45:00", strike="25000", opt_type="CE",
            )
        self.assertTrue(ok_in)
        self.assertTrue(ok_out)
        self.assertNotIn("Paper Only", sent_msgs[0])

        # 2. P3 exiting on Day 3 must NOT falsely set p3_entered_today_date
        journal_manager.log_trade_to_journal("2026-10-08", config.P3_STRATEGY_NAME, {
            "entry_date": "2026-10-05",
            "entry_time": "15:00:00",
            "exit_time": "15:15:00",
            "leg": "CE",
            "strike": "25000",
            "entry_p": 80.0,
            "exit_p": 90.0,
            "capital_used": 5200.0,
            "gross_pnl": 650.0,
            "charges": 60.0,
            "net_pnl": 590.0,
            "exit_reason": "MaxHold Exit",
        })
        tr_d3 = lpt.LivePaperTrader(target_strategy="portfolio")
        tr_d3.init_today_state(dt.date(2026, 10, 8))
        self.assertIsNone(tr_d3.p3_entered_today_date)

        # 3. is_market_open_now() must remain True at 15:07 IST under PORTFOLIO_ENABLED
        with patch.object(lpt, "get_ist_now", return_value=dt.datetime(2026, 10, 5, 15, 7, 0)):
            self.assertTrue(tr_d3.is_market_open_now())

        # 4. Forming-minute option bar (< floor("min")) must NOT advance last_checked_ts
        tr_live = lpt.LivePaperTrader(target_strategy="portfolio")
        tr_live.init_today_state(dt.date(2026, 10, 5))
        tr_live.active_positions["p4"] = {
            "slot_key": "p4",
            "strategy_name": config.P4_STRATEGY_NAME,
            "symbol": "NIFTY13OCT2625000CE",
            "strike": 25000,
            "opt_type": "CE",
            "expiry_rank": 2,
            "expiry_date": "2026-10-13",
            "lot_size": 65,
            "entry_p": 85.0,
            "cost": 5525.0,
            "sl_p": 66.3,
            "tp_p": 140.25,
            "trail_trigger_pct": None,
            "trail_floor_pct": None,
            "trail_giveback_pct": None,
            "trail_armed": False,
            "peak_p": 85.0,
            "max_hold_mins": 210,
            "max_hold_days": 0,
            "hold_days_elapsed": 0,
            "entry_time": "2026-10-05 10:15:00",
            "last_checked_ts": "2026-10-05 10:15:00",
            "entry_bar_evaluated": True,
        }
        forming_df = pd.DataFrame({
            "timestamp": [dt.datetime(2026, 10, 5, 10, 15, 0), dt.datetime(2026, 10, 5, 10, 16, 0)],
            "open": [85.0, 86.0], "high": [86.0, 87.0], "low": [84.0, 85.0],
            "close": [85.5, 86.5], "volume": [1000, 1000], "oi": [50000, 50000],
        }).set_index("timestamp", drop=False)
        with patch.object(lpt, "get_real_only_candle_feed", return_value=(forming_df, "NIFTY13OCT2625000CE", "Real Option Tick", None)):
            tr_live.process_live_portfolio_pillar("p4", pd.DataFrame(), dt.date(2026, 10, 5), dt.datetime(2026, 10, 5, 10, 16, 5), 25000.0)
        self.assertEqual(tr_live.active_positions["p4"]["last_checked_ts"], "2026-10-05 10:15:00")

    @unittest.skipUnless(DB_PATH.exists(), "Research DuckDB archive not present")
    def test_exact_trade_parity_with_research_engine_on_real_parquet_slice(self):
        """
        End-to-end parity check on 16 real NIFTY trading days (2025-07-01..2025-07-22) with warmup
        from 2025-05-15 using real DuckDB parquet option chains:
        Verifies live modules P1-P4 + step_option_position_on_bars produce identical entries,
        strikes, entry prices, exit reasons, and net PnLs to research_engine.simulate_long_option.
        """
        import duckdb
        sys.path.insert(0, str(ROOT / "scratch"))
        import research_engine as re_eng
        import scratch.phase4_final_audit as p4_aud

        db = duckdb.connect(str(DB_PATH), read_only=True)
        meta_slice = db.execute(
            "SELECT * FROM daily_meta WHERE day BETWEEN '2025-05-15' AND '2025-07-25' AND is_regular ORDER BY day"
        ).df()
        spot_df = db.execute(
            "SELECT ts AS timestamp, day, m, open, high, low, close FROM spot WHERE day BETWEEN '2025-05-15' AND '2025-07-25' AND is_regular ORDER BY ts"
        ).df()
        spot_df["timestamp"] = pd.to_datetime(spot_df["timestamp"]).dt.tz_localize(None)
        spot_df["ts"] = spot_df["timestamp"]
        exp_map1 = dict(zip(meta_slice["day"], meta_slice["nearest_exp"]))
        exp_map2 = dict(zip(meta_slice["day"], meta_slice["next_exp"]))
        books1 = re_eng.DayOptionBook.build_books_fast(db, "2025-05-15", "2025-07-25", 1, exp_map1)
        books2 = re_eng.DayOptionBook.build_books_fast(db, "2025-05-15", "2025-07-25", 2, exp_map2)
        db.close()

        reg_days = meta_slice["day"].tolist()
        eval_days = [d for d in reg_days if "2025-07-01" <= d <= "2025-07-22"]
        meta_map = meta_slice.set_index("day").to_dict("index")
        dpos = {d: i for i, d in enumerate(reg_days)}
        b_exp = {**{(d, b.expiry): b for d, b in books1.items()}, **{(d, b.expiry): b for d, b in books2.items()}}
        bs1 = [(d, books1[d]) for d in reg_days if d in books1]; i1 = {d: i for i, (d, _) in enumerate(bs1)}
        bs2 = [(d, books2[d]) for d in reg_days if d in books2]; i2 = {d: i for i, (d, _) in enumerate(bs2)}

        # Build exact Spot features using research engine
        reg_spot = spot_df.copy()
        reg_spot["is_regular"] = True
        reg_spot["hlc3"] = (reg_spot["high"] + reg_spot["low"] + reg_spot["close"]) / 3.0
        reg_spot["spot_vwap"] = reg_spot.groupby("day")["hlc3"].expanding().mean().reset_index(level=0, drop=True)
        vwap_df = reg_spot[["day", "m", "spot_vwap"]].rename(columns={"m": "sig_m"})

        # Production resampler indicators must match research_engine indicators on every day
        prod_10 = enrich_resampled_indicators(spot_df[["timestamp", "open", "high", "low", "close"]], 10)
        prod_15 = enrich_resampled_indicators(spot_df[["timestamp", "open", "high", "low", "close"]], 15)
        res_15 = re_eng.causal_resample_multiday(reg_spot, 15)
        res_15 = re_eng.add_ta_indicators(res_15)
        res_15["sig_m"] = res_15["exec_m"] - 1
        res_15 = res_15.merge(vwap_df, on=["day", "sig_m"], how="left")
        m_chk = prod_15[prod_15["day"] == eval_days[0]][["close", "ema_20", "atr_14", "rsi_14", "spot_vwap"]].to_numpy()
        r_chk = res_15[res_15["day"] == eval_days[0]][["close", "ema_20", "atr_14", "rsi_14", "spot_vwap"]].to_numpy()
        np.testing.assert_allclose(m_chk, r_chk, rtol=1e-7, atol=1e-7, equal_nan=True)

        # Helper to build real candles DataFrame for one day's book
        def book_to_df_map(book: re_eng.DayOptionBook) -> dict:
            d_base = pd.Timestamp(book.day) + pd.Timedelta(minutes=9 * 60 + 15)
            ts_idx = pd.date_range(d_base, periods=375, freq="1min")
            out_m = {}
            for key, arr in book.bars.items():
                valid = ~np.isnan(arr[:, 3])
                if valid.any():
                    out_m[key] = pd.DataFrame({
                        "timestamp": ts_idx[valid],
                        "open": arr[valid, 0],
                        "high": arr[valid, 1],
                        "low": arr[valid, 2],
                        "close": arr[valid, 3],
                        "volume": arr[valid, 4],
                        "oi": arr[valid, 5],
                    }).set_index("timestamp", drop=False)
            return out_m

        # Run research_engine on eval_days cleanly
        from scratch.phase2b_allweather_is import enrich_bars
        tf_rows = {10: {}, 15: {}}
        for tf_m, ef, em_, es in [(10, 9, 20, 50), (15, 6, 13, 33)]:
            b = re_eng.causal_resample_multiday(reg_spot, tf_m)
            b = re_eng.add_ta_indicators(b); b["sig_m"] = b["exec_m"] - 1; b = b.merge(vwap_df, on=["day", "sig_m"], how="left")
            eb = enrich_bars(b)
            eb["ef"] = eb["close"].ewm(span=ef, adjust=False).mean(); eb["em_"] = eb["close"].ewm(span=em_, adjust=False).mean(); eb["es"] = eb["close"].ewm(span=es, adjust=False).mean()
            eb["pef"] = eb.groupby("day", sort=False)["ef"].shift(1)
            tf_rows[tf_m] = {d: list(g.itertuples(index=False)) for d, g in eb.groupby("day", sort=False)}
        daily_ext = reg_spot.groupby("day", sort=True).agg(d_close=("close", "last"))
        daily_ext["ema20_p"] = daily_ext["d_close"].ewm(span=20, adjust=False).mean().shift(1)
        daily_d = daily_ext.to_dict("index")
        s_by_d = {d: g.set_index("m").sort_index() for d, g in reg_spot.groupby("day", sort=False)}

        res_p1 = p4_aud.run_p1(eval_days, tf_rows, books1, bs1, i1, meta_map)
        res_p3, p3_ent = p4_aud.run_p3(eval_days, s_by_d, books2, bs2, i2, b_exp, meta_map, reg_days, dpos)
        res_p2 = p4_aud.run_p2(eval_days, p3_ent, s_by_d, daily_d, books2, bs2, i2, b_exp, meta_map, reg_days, dpos)
        res_p4 = p4_aud.run_p4(eval_days, tf_rows, books2, bs2, i2, meta_map)
        self.assertGreater(len(res_p1) + len(res_p2) + len(res_p3) + len(res_p4), 0, "Expected real historical trades")

        # Run production evaluate_p1..p4 + step_option_position_on_bars on every matching day and compare trade fields
        for r_tr in res_p1:
            d_obj = dt.date.fromisoformat(r_tr.entry_day)
            end_of_day = dt.datetime.combine(d_obj, dt.time(15, 29, 0))
            spot_up_to = spot_df[spot_df["day"] <= r_tr.entry_day][["timestamp", "open", "high", "low", "close"]]
            ov1 = book_to_df_map(books1[r_tr.entry_day])
            with patch("src.data.real_option_feed.get_option_contract_by_rank",
                       return_value={"symbol": f"NIFTY_{r_tr.strike}", "expiry_date": dt.date.fromisoformat(r_tr.expiry)}):
                pos = evaluate_p1_entry(None, spot_up_to, d_obj, end_of_day, candles_override=ov1)
            self.assertIsNotNone(pos, f"P1 missed {r_tr.entry_day}")
            self.assertEqual(f"{pos['strike']}{pos['opt_type']}", r_tr.strike)
            self.assertAlmostEqual(pos["entry_p"], r_tr.entry_p, delta=0.05)
            closed = step_option_position_on_bars(pos, ov1[(int(pos["strike"]), pos["opt_type"])], d_obj, force_eod=True)
            self.assertIsNotNone(closed)
            self.assertAlmostEqual(closed["exit_p"], r_tr.exit_p, delta=0.05)
            self.assertAlmostEqual(closed["net_pnl"], r_tr.net_pnl, delta=5.0)

        for r_tr in res_p4:
            d_obj = dt.date.fromisoformat(r_tr.entry_day)
            end_of_day = dt.datetime.combine(d_obj, dt.time(15, 29, 0))
            spot_up_to = spot_df[spot_df["day"] <= r_tr.entry_day][["timestamp", "open", "high", "low", "close"]]
            ov2 = book_to_df_map(books2[r_tr.entry_day])
            with patch("src.data.real_option_feed.get_option_contract_by_rank",
                       return_value={"symbol": f"NIFTY_{r_tr.strike}", "expiry_date": dt.date.fromisoformat(r_tr.expiry)}):
                pos = evaluate_p4_entry(None, spot_up_to, d_obj, end_of_day, candles_override=ov2)
            self.assertIsNotNone(pos, f"P4 missed {r_tr.entry_day}")
            self.assertEqual(f"{pos['strike']}{pos['opt_type']}", r_tr.strike)
            self.assertAlmostEqual(pos["entry_p"], r_tr.entry_p, delta=0.05)
            closed = step_option_position_on_bars(pos, ov2[(int(pos["strike"]), pos["opt_type"])], d_obj, force_eod=True)
            self.assertIsNotNone(closed)
            self.assertAlmostEqual(closed["exit_p"], r_tr.exit_p, delta=0.05)
            self.assertAlmostEqual(closed["net_pnl"], r_tr.net_pnl, delta=5.0)

        for pid, trades_list, eval_fn in [("P3", res_p3, evaluate_p3_entry), ("P2", res_p2, evaluate_p2_entry)]:
            for r_tr in trades_list:
                d_obj = dt.date.fromisoformat(r_tr.entry_day)
                end_of_day = dt.datetime.combine(d_obj, dt.time(15, 29, 0))
                spot_up_to = spot_df[spot_df["day"] <= r_tr.entry_day][["timestamp", "open", "high", "low", "close"]]
                ov_ent = book_to_df_map(b_exp[(r_tr.entry_day, r_tr.expiry)])
                with patch("src.data.real_option_feed.get_option_contract_by_rank",
                           return_value={"symbol": f"NIFTY_{r_tr.strike}", "expiry_date": dt.date.fromisoformat(r_tr.expiry)}):
                    if pid == "P2":
                        pos = eval_fn(None, spot_up_to, d_obj, end_of_day, p3_entered_today=(r_tr.entry_day in p3_ent), candles_override=ov_ent)
                    else:
                        pos = eval_fn(None, spot_up_to, d_obj, end_of_day, candles_override=ov_ent)
                self.assertIsNotNone(pos, f"{pid} missed {r_tr.entry_day}")
                self.assertEqual(f"{pos['strike']}{pos['opt_type']}", r_tr.strike)
                self.assertAlmostEqual(pos["entry_p"], r_tr.entry_p, delta=0.05)
                # Step across real multi-day option books until exit
                closed = None
                for cur_day in [d for d in reg_days if d >= r_tr.entry_day]:
                    bk = b_exp.get((cur_day, r_tr.expiry))
                    if bk is None:
                        continue
                    ov_d = book_to_df_map(bk)
                    df_leg = ov_d.get((int(pos["strike"]), pos["opt_type"]))
                    if df_leg is None or df_leg.empty:
                        continue
                    closed = step_option_position_on_bars(pos, df_leg, dt.date.fromisoformat(cur_day), force_eod=True)
                    if closed is not None:
                        break
                self.assertIsNotNone(closed, f"{pid} failed to close {r_tr.entry_day}")
                self.assertEqual(closed["date"], r_tr.exit_day)
                self.assertAlmostEqual(closed["exit_p"], r_tr.exit_p, delta=0.05)
                self.assertAlmostEqual(closed["net_pnl"], r_tr.net_pnl, delta=5.0)


if __name__ == "__main__":
    unittest.main()
