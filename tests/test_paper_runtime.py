import datetime as dt
import json
import logging
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd

import live_paper_trader as live
from config import config, option_charges, futures_charges
from src.data.smartapi_client import _SmartApiLogFilter
from src.notifications import notifier
from src.notifications.telegram_interactive_bot import (
    format_portfolio_summary_card,
    format_live_status_card,
)
from src.strategies.nifty_futures_trend import step_futures_bars
from src.utils.market_calendar import is_trading_day, weekly_expiry


class PaperRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        original_directory = os.getcwd()
        os.chdir(self.work.name)
        self.addCleanup(os.chdir, original_directory)

        from src.utils import journal_manager as journal
        from src.notifications import telegram_interactive_bot as tg_bot

        work_data = os.path.join(self.work.name, "data")
        os.makedirs(work_data, exist_ok=True)
        for mod, attr, val in (
            (journal, "DATA_DIR", work_data),
            (journal, "TRADE_JOURNAL_CSV", os.path.join(work_data, "trade_journal.csv")),
            (journal, "TRADE_JOURNAL_MD", os.path.join(work_data, "trade_journal.md")),
            (journal, "ACTIVE_POSITIONS_JSON", os.path.join(work_data, "active_positions.json")),
            (journal, "AUDITED_DAYS_JSON", os.path.join(work_data, "audited_days.json")),
            (journal, "LEDGER_CSV", os.path.join(work_data, "paper_trading_ledger.csv")),
            (journal, "FUTURES_JOURNAL_CSV", os.path.join(work_data, "futures_journal.csv")),
            (journal, "FUTURES_STATE_JSON", os.path.join(work_data, "futures_state.json")),
            (live, "CANDLE_FILE", os.path.join(work_data, "nifty_1min_real.csv")),
            (live, "BANKNIFTY_CANDLE_FILE", os.path.join(work_data, "banknifty_1min_real.csv")),
            (live, "FUTURES_CANDLE_FILE", os.path.join(work_data, "nifty_fut_1min_real.csv")),
            (tg_bot, "DATA_DIR", work_data),
            (tg_bot, "ACTIVE_POS_FILE", os.path.join(work_data, "active_positions.json")),
            (tg_bot, "JOURNAL_CSV_FILE", os.path.join(work_data, "trade_journal.csv")),
            (tg_bot, "FUTURES_JOURNAL_CSV_FILE", os.path.join(work_data, "futures_journal.csv")),
            (tg_bot, "JOURNAL_MD_FILE", os.path.join(work_data, "trade_journal.md")),
        ):
            self.enterContext(patch.object(mod, attr, val))

        self.trader = live.LivePaperTrader()
        self.trader.smart_api = Mock()
        self.trader.smart_api.ltpData.return_value = {"status": True, "data": {"ltp": 120}}
        self.now = dt.datetime(2026, 11, 23, 10, 0)

    def test_budget_calendar_and_charges(self):
        self.assertEqual(config.MAX_CONCURRENT_POSITIONS, 2)
        self.assertEqual(config.INITIAL_CAPITAL, 100000.0)
        self.assertEqual(config.FUTURES_INITIAL_CAPITAL, 350000.0)
        summary_txt = format_portfolio_summary_card()[0]
        self.assertIn("100,000", summary_txt)
        self.assertIn("350,000", summary_txt)
        self.assertEqual(weekly_expiry(dt.date(2026, 11, 23)), dt.date(2026, 11, 23))
        self.assertTrue(is_trading_day(dt.date(2026, 11, 9)))
        self.assertFalse(is_trading_day(dt.date(2026, 11, 24)))
        self.assertEqual(
            round(option_charges(8000, 10000, "2026-04-01") - option_charges(8000, 10000, "2026-03-31"), 2),
            5,
        )
        fut_chg = futures_charges(1600000.0, 1620000.0, "2026-12-04", lots=1)
        self.assertGreater(fut_chg, 300.0)

    def test_sdk_filter_excludes_request_logs(self):
        record = logging.LogRecord(
            "logzero",
            logging.ERROR,
            os.path.join("site-packages", "SmartApi", "smartConnect.py"),
            1,
            "fixture",
            (),
            None,
        )
        self.assertFalse(_SmartApiLogFilter().filter(record))

    def test_second_slot_paper_scalper_entry_alert_exit_and_journal(self):
        from src.utils import journal_manager as journal
        from src.strategies import nifty_1m_scalper as scalper

        self.trader.active_positions["s1"] = {"cost": 9500, "entry_time": self.now}
        # An active overnight Futures F1 position must NEVER exhaust Option slots/budget
        self.trader.active_positions["f1"] = {
            "cost": 165000,
            "entry_time": self.now - dt.timedelta(days=2),
            "instrument_type": "FUTURES",
        }

        stamps = pd.date_range(end=self.now - dt.timedelta(minutes=1), periods=10, freq="min")
        spot = pd.DataFrame({
            "timestamp": stamps,
            "open": 25000,
            "close": 25001,
            "high": 25002,
            "low": 24998,
        })
        contract = {"token": "1", "symbol": "TESTCE"}
        fills = pd.DataFrame({"close": [100]}, index=stamps[-1:])
        self.trader.smart_api.getMarketData.return_value = {
            "data": {
                "fetched": [
                    {
                        "symbolToken": "1",
                        "depth": {"sell": [{"price": 101}], "buy": [{"price": 110}]},
                    }
                ]
            }
        }
        for name, filename in (
            ("DATA_DIR", "data"),
            ("TRADE_JOURNAL_CSV", "data/journal.csv"),
            ("TRADE_JOURNAL_MD", "data/journal.md"),
            ("ACTIVE_POSITIONS_JSON", "data/active_positions.json"),
            ("LEDGER_CSV", "data/ledger.csv"),
        ):
            self.enterContext(patch.object(journal, name, filename))
        self.enterContext(patch.object(live, "git_sync_push"))
        self.enterContext(patch.object(live, "get_ist_now", return_value=self.now))
        self.enterContext(patch.object(scalper, "determine_morning_bias", return_value=1))
        self.enterContext(patch.object(scalper, "check_pullback_trigger", return_value=True))
        self.enterContext(patch.object(live, "get_active_option_contract", return_value=contract))
        self.enterContext(
            patch.object(
                live,
                "select_dynamic_affordable_strike",
                return_value=(25000, fills, "TESTCE", "fixture", 100, 6500),
            )
        )
        entry = self.enterContext(patch.object(live, "send_trade_entry_alert", return_value=True))
        self.trader.process_live_strategy_2(spot, self.now.date(), self.now, 25000)
        entry.assert_called_once()
        self.assertEqual(self.trader._deployed_option_capital(), 16000)
        self.enterContext(patch.object(live, "fetch_real_option_candles", return_value=pd.DataFrame()))
        self.enterContext(patch.object(live, "send_trade_exit_alert", return_value=True))
        self.trader.process_live_strategy_2(spot, self.now.date(), self.now + dt.timedelta(minutes=1), 25000)
        row = pd.read_csv("data/journal.csv").iloc[0]
        self.assertEqual(row["strategy"], "Strategy 2: Nifty 1M Pullback Scalper")
        self.assertEqual(row["quoted_net_pnl"], round(9 * 65 - option_charges(101 * 65, 110 * 65, self.now.date()), 2))
        self.assertEqual(row["record_type"], "forward_paper")
        self.assertTrue(row["entry_alert_accepted"] and row["exit_alert_accepted"])
        self.assertEqual(json.loads(row["entry_depth"])["quotes"]["1"], 101)
        self.assertEqual(json.loads(row["exit_depth"])["quotes"]["1"], 110)
        saved = json.loads(Path("data/active_positions.json").read_text())
        self.assertNotIn("s2", saved)
        self.assertIn("f1", saved)

    def test_paper_telegram_outage_does_not_block_scans_or_starve_other_book(self):
        path = Path(self.work.name) / "pending.json"
        env = {"TELEGRAM_CHAT_ID":"123","TELEGRAM_BOT_TOKEN":"fixture","NFOP_SESSION":"morning"}
        with patch.object(notifier,"SENT_ALERTS_FILE",str(path)), patch.dict(os.environ,env), \
                patch("requests.post",side_effect=TimeoutError) as post, \
                patch("urllib.request.urlopen") as fallback, patch("time.sleep") as sleep:
            for key in ("A","B"):
                self.assertFalse(notifier.send_telegram_alert(key,alert_key=key))
            notifier.retry_pending_alerts()
            self.assertEqual(post.call_count,3)
            self.assertEqual(post.call_args.kwargs["timeout"],2)
            fallback.assert_not_called()
            sleep.assert_not_called()
            self.assertEqual(list(json.loads(path.read_text())),["B","A"])
            post.side_effect = None
            post.return_value.status_code = 200
            post.return_value.json.return_value = {"ok":True,"result":{"message_id":42}}
            notifier.retry_pending_alerts()
            self.assertTrue(notifier.is_alert_already_sent("B"))
            self.assertFalse(notifier.is_alert_already_sent("A"))

    def test_telegram_restart_retry_and_legacy_dedup(self):
        self.assertEqual(notifier.normalize_strategy_code("Strategy 1: BankNIFTY 15M Directional Breakout"), "S1")
        self.assertEqual(notifier.normalize_strategy_code("Strategy 2: BankNIFTY 15M Directional Breakout"), "S1")
        self.assertEqual(notifier.normalize_strategy_code("Strategy 2: Nifty 1M Pullback Scalper"), "S2")
        self.assertEqual(notifier.normalize_strategy_code("Strategy 3: Nifty 1M Pullback Scalper"), "S2")
        self.assertEqual(notifier.normalize_strategy_code("Strategy 4: Nifty 1M Pullback Scalper"), "S2")
        self.assertEqual(notifier.normalize_strategy_code("Strategy 1: Nifty 15M Directional Breakout"), "N15")
        self.assertEqual(notifier.normalize_strategy_code("Strategy 3: Nifty Decoupled Asymmetric Strangle (DAS)"), "DAS")
        self.assertEqual(notifier.normalize_strategy_code("Futures F1: Nifty 15M SMA 10/30 Trend"), "F1")

        path = Path(self.work.name) / "alerts.json"
        path.write_text(json.dumps({"legacy": "timestamp"}))
        with patch.object(notifier, "SENT_ALERTS_FILE", str(path)), patch.dict(
            os.environ, {"TELEGRAM_CHAT_ID": "123", "TELEGRAM_BOT_TOKEN": ""}
        ):
            self.assertTrue(notifier.is_alert_already_sent("legacy"))
            self.assertFalse(notifier.send_telegram_alert("summary", alert_key="SUMMARY:test"))
            self.assertFalse(notifier.is_alert_already_sent("SUMMARY:test"))
            with patch.dict(os.environ, {"TELEGRAM_BOT_TOKEN": "fixture"}), patch("requests.post") as post:
                post.return_value.status_code = 200
                post.return_value.json.return_value = {"ok": True, "result": {"message_id": 42}}
                notifier.retry_pending_alerts()
                notifier.retry_pending_alerts()
                post.assert_called_once()
                self.assertEqual(json.loads(path.read_text())["SUMMARY:test"]["message_id"], 42)

    def test_trailing_stop_survives_restart(self):
        position = {
            "entry_time": self.now,
            "entry_p": 100,
            "cost": 3000,
            "sl_p": 75,
            "target_p": 180,
            "strike": 63000,
            "opt_type": "CE",
            "contract": {"symbol": "TEST", "token": "1"},
            "symbol": "TEST",
        }
        self.trader.active_positions["s1"] = position
        bars = pd.DataFrame(
            [{"high": 104, "low": 99, "close": 101}, {"high": 151, "low": 105, "close": 120}],
            index=[self.now + dt.timedelta(minutes=i) for i in (1, 2)],
        )
        poll = self.now + dt.timedelta(minutes=3)
        with patch.object(live, "fetch_real_option_candles", return_value=bars), patch.object(live, "send_trade_exit_alert"):
            self.trader.process_live_strategy_1(pd.DataFrame(), poll.date(), poll, 63000)
            self.assertEqual(position["sl_p"], 110)
            self.trader.init_today_state(poll.date())
            with patch.object(self.trader, "on_trade_exit") as close:
                self.trader.process_live_strategy_1(pd.DataFrame(), poll.date(), poll, 63000)
                close.assert_not_called()
                bars.loc[poll] = [115, 108, 111]
                self.trader.process_live_strategy_1(pd.DataFrame(), poll.date(), poll + dt.timedelta(minutes=1), 63000)
                self.assertEqual(close.call_args.args[2]["exit_reason"], "Profit Floor Hit (+10%)")

    def test_futures_overnight_survives_eod_and_restart(self):
        yesterday = dt.datetime(2026, 11, 20, 14, 15)
        today_eod = dt.datetime(2026, 11, 23, 15, 5)
        self.trader.active_positions["s1"] = {
            "entry_time": yesterday,
            "entry_p": 100,
            "cost": 6500,
            "sl_p": 86,
            "target_p": 160,
            "strike": 25000,
            "opt_type": "CE",
            "symbol": "OLDOPT",
        }
        self.trader.active_positions["f1"] = {
            "entry_time": yesterday,
            "entry_date": str(yesterday.date()),
            "entry_p": 25500.0,
            "sl_p": 25300.0,
            "cost": 165000.0,
            "opt_type": "LONG",
            "direction": "LONG",
            "instrument_type": "FUTURES",
            "symbol": "NIFTY26NOVFUT",
            "strike": "NIFTY26NOVFUT",
            "lot_size": 65,
            "lots": 1,
            "contract": {"token": "99", "symbol": "NIFTY26NOVFUT", "expiry_date": "2026-11-26", "exch_seg": "NFO"},
        }
        self.trader.save_active_positions()
        # Next trading day init restores F1 overnight, drops yesterday's intraday S1
        self.trader.init_today_state(today_eod.date())
        self.assertIsNone(self.trader.active_positions["s1"])
        self.assertIsNotNone(self.trader.active_positions["f1"])
        self.assertEqual(self.trader.active_positions["f1"]["symbol"], "NIFTY26NOVFUT")

        # EOD accounting must never force-close overnight F1
        self.addCleanup(patch.stopall)
        patch("live_paper_trader.time.sleep").start()
        with (
            patch.object(live, "get_ist_now", return_value=today_eod),
            patch.object(live, "sync_and_update_candles"),
            patch.object(live, "sync_futures_candles", return_value=(pd.DataFrame(), None)),
            patch.object(live, "is_alert_already_sent", return_value=False),
            patch.object(live, "mark_day_as_audited"),
            patch("src.utils.git_sync.git_sync_pull"),
            patch.object(live, "send_daily_summary_alert") as summary_mock,
        ):
            self.trader.run_eod_accounting()
            self.assertIsNotNone(self.trader.active_positions["f1"])
            self.assertIn("LONG NIFTY26NOVFUT", summary_mock.call_args.kwargs["futures_open_note"])
            self.assertEqual(summary_mock.call_args.kwargs["futures_balance"], config.FUTURES_INITIAL_CAPITAL)

    def test_futures_sma10_30_entry_reversal_and_journal(self):
        from src.utils import journal_manager as journal

        # Build 45 clean 15-minute bars (expanding into 1m bars): sideways -> sharp rally -> sharp drop
        closes_15m = [25000.0] * 31 + [25020 + i * 25 for i in range(6)] + [25140 - i * 40 for i in range(8)]
        rows_1m = []
        base_dt = dt.datetime(2026, 11, 2, 9, 15)
        bar_idx = 0
        for val in closes_15m:
            day_off = bar_idx // 24
            slot_in_day = bar_idx % 24
            t0 = base_dt + dt.timedelta(days=day_off, minutes=slot_in_day * 15)
            for m in range(15):
                ts = t0 + dt.timedelta(minutes=m)
                rows_1m.append({
                    "timestamp": ts,
                    "open": val - 3,
                    "high": val + 5,
                    "low": val - 5,
                    "close": val,
                    "volume": 100,
                })
            bar_idx += 1
        df_1m = pd.DataFrame(rows_1m)
        contract = {"token": "58875", "symbol": "NIFTY24NOV26FUT", "expiry_date": dt.date(2026, 11, 24), "exch_seg": "NFO", "lotsize": 65}

        # Cursor sits at bar index 30 (before the bullish cross & bearish reversal)
        ts_15m_start = df_1m["timestamp"].dt.floor("15min").unique()[30]
        last_1m = (pd.Timestamp(ts_15m_start) + dt.timedelta(minutes=14)).to_pydatetime()
        last_15m = pd.Timestamp(ts_15m_start).to_pydatetime()
        now_end = pd.Timestamp(df_1m["timestamp"].iloc[-1]).to_pydatetime() + dt.timedelta(minutes=1)

        pos, opened, closed, n1m, n15m = step_futures_bars(
            df_1m, None, last_1m, last_15m, now_end, contract=contract
        )
        self.assertGreaterEqual(len(opened), 1)
        self.assertGreaterEqual(len(closed), 1)
        self.assertIsNotNone(n15m)

        with patch.object(journal, "DATA_DIR", os.path.join(self.work.name, "data")), \
             patch.object(journal, "TRADE_JOURNAL_CSV", os.path.join(self.work.name, "data", "trade_journal.csv")), \
             patch.object(journal, "TRADE_JOURNAL_MD", os.path.join(self.work.name, "data", "trade_journal.md")), \
             patch.object(journal, "ACTIVE_POSITIONS_JSON", os.path.join(self.work.name, "data", "active_positions.json")):
            journal.log_futures_trade_to_journal(closed[0])
            journal.log_futures_trade_to_journal(closed[0])  # Dedup check
            df_fj = pd.read_csv(os.path.join(self.work.name, "data", "futures_journal.csv"))
            self.assertEqual(len(df_fj), 1)
            md_txt = Path(os.path.join(self.work.name, "data", "trade_journal.md")).read_text(encoding="utf-8")
            self.assertIn("Futures F1", md_txt)

        # Render live status card cleanly for both Futures F1 overnight position & S2 Paper-Only Option
        fut_card_pos = pos or {
            "entry_time": dt.datetime(2026, 11, 20, 10, 0).isoformat(),
            "entry_p": 25100,
            "sl_p": 24900,
            "cost": 165000,
            "direction": "LONG",
            "symbol": "NIFTY24NOV26FUT",
            "instrument_type": "FUTURES",
        }
        with patch("src.notifications.telegram_interactive_bot.load_live_active_positions", return_value={"f1": fut_card_pos}):
            card_txt, _ = format_live_status_card()
            self.assertIn("Futures F1", card_txt)
            self.assertIn("SMA 10/30", card_txt)
            self.assertNotIn("Decoupled", card_txt)

    def test_s1_breakout_survives_poll_latency_and_s2_grace_window(self):
        from src.strategies import nifty_1m_scalper as scalper

        day = dt.date(2026, 12, 7)
        box_ts = pd.date_range("2026-12-07 09:15:00", periods=16, freq="min")
        rows = [
            {"timestamp": ts, "open": 64080.0, "high": 64150.0, "low": 64000.0, "close": 64050.0, "volume": 0}
            for ts in box_ts
        ]
        # Warm up 20-EMA then close cleanly below lower trigger (64000 - 40 = 63960) at 09:58
        for i in range(28):
            ts = dt.datetime(2026, 12, 7, 9, 31) + dt.timedelta(minutes=i)
            c_px = 64020.0 if ts.strftime("%H:%M") < "09:58" else 63905.0
            rows.append({"timestamp": ts, "open": c_px + 5, "high": c_px + 10, "low": c_px - 5, "close": c_px, "volume": 0})
        df_bn = pd.DataFrame(rows)

        contract = {"token": "9001", "symbol": "BANKNIFTY29DEC2661600PE", "expiry_date": "2026-12-29", "exch_seg": "NFO"}
        # At 4m lag (within 5m grace), S1 still enters and triggers alert
        lag4 = dt.datetime(2026, 12, 7, 10, 2, 0)
        with (
            patch.object(live, "get_active_option_contract", return_value=contract),
            patch.object(live, "get_banknifty_dte", return_value=22.0 / 365.25),
            patch.object(live, "send_trade_entry_alert", return_value=True) as s1_entry,
            patch.object(live, "git_sync_push"),
            patch("live_paper_trader.time.sleep"),
        ):
            self.trader.smart_api.ltpData.return_value = {"status": True, "data": {"ltp": 300.0}}
            self.trader.process_live_strategy_1(df_bn, day, lag4, 63905.0)
            s1_entry.assert_called_once()
            self.assertIsNotNone(self.trader.active_positions["s1"])

        # Beyond 5m lag (e.g. 6m old), fresh trader does not chase stale breakout
        fresh_trader = live.LivePaperTrader()
        fresh_trader.smart_api = Mock()
        fresh_trader.smart_api.ltpData.return_value = {"status": True, "data": {"ltp": 300.0}}
        lag6 = dt.datetime(2026, 12, 7, 10, 4, 0)
        with patch.object(live, "send_trade_entry_alert") as stale_entry, patch("live_paper_trader.time.sleep"):
            fresh_trader.process_live_strategy_1(df_bn, day, lag6, 63905.0)
            stale_entry.assert_not_called()
            self.assertIsNone(fresh_trader.active_positions["s1"])

        # S2 pullback grace allows 2m 45s poll latency (<= 3m)
        stamps = pd.date_range("2026-12-07 09:15:00", periods=10, freq="min")
        df_s2 = pd.DataFrame({"timestamp": stamps, "open": 25000.0, "high": 25005.0, "low": 24995.0, "close": 25001.0})
        fills = pd.DataFrame({"close": [100.0]}, index=stamps[-1:])
        with (
            patch.object(scalper, "determine_morning_bias", return_value=1),
            patch.object(scalper, "check_pullback_trigger", return_value=True),
            patch.object(live, "get_active_option_contract", return_value={"token": "1", "symbol": "TESTCE"}),
            patch.object(live, "select_dynamic_affordable_strike", return_value=(25000, fills, "TESTCE", "fixture", 100.0, 6500.0)),
            patch.object(live, "send_trade_entry_alert", return_value=True) as s2_entry,
            patch.object(live, "git_sync_push"),
        ):
            poll_s2 = stamps[-1].to_pydatetime() + dt.timedelta(minutes=2, seconds=45)
            fresh_trader.process_live_strategy_2(df_s2, day, poll_s2, 25001.0)
            s2_entry.assert_called_once()
            self.assertIsNotNone(fresh_trader.active_positions["s2"])

    def test_eod_accounting_reconciles_missed_sibling_and_notifies(self):
        from src.utils import journal_manager as journal

        day = dt.date(2026, 12, 7)
        eod_dt = dt.datetime(2026, 12, 7, 15, 6, 0)
        # Seed S2 trade already logged earlier in the day, leaving S1 missing
        journal.log_trade_to_journal(
            day,
            "Strategy 2: Nifty 1M Pullback Scalper",
            {
                "opt_type": "CE",
                "strike": "NIFTY08DEC2625800CE",
                "entry_time": "09:21:36",
                "exit_time": "09:23:56",
                "entry_p": 117.33,
                "exit_p": 103.32,
                "cost": 7626.45,
                "gross_pnl": -910.65,
                "charges": 63.53,
                "net_pnl": -974.18,
                "exit_reason": "SL Hit (-11.5%)",
                "record_type": "forward_paper",
            },
        )
        # Attempt duplicate BankNIFTY log under both new and legacy strategy labels later
        pd.DataFrame({"timestamp": ["2026-12-07 09:15:00", "2026-12-07 15:15:00"], "close": [25800, 25750]}).to_csv(live.CANDLE_FILE, index=False)
        pd.DataFrame({"timestamp": ["2026-12-07 09:15:00", "2026-12-07 15:15:00"], "close": [64100, 63900]}).to_csv(live.BANKNIFTY_CANDLE_FILE, index=False)

        missed_bn = {
            "trade_occurred": True,
            "is_open": False,
            "symbol": "BANKNIFTY29DEC2661600PE",
            "strike": "BANKNIFTY29DEC2661600PE",
            "opt_type": "PE",
            "entry_time": "09:58:00",
            "exit_time": "15:15:00",
            "entry_p": 304.16,
            "exit_p": 242.03,
            "cost": 9124.80,
            "gross_pnl": -1863.90,
            "charges": 65.25,
            "net_pnl": -1929.15,
            "exit_reason": "EOD (15:15)",
            "data_feed": "Real Option Tick",
        }

        with (
            patch("live_paper_trader.time.sleep"),
            patch.object(live, "get_ist_now", return_value=eod_dt),
            patch.object(live, "sync_and_update_candles"),
            patch.object(live, "sync_futures_candles", return_value=(pd.DataFrame(), None)),
            patch.object(live, "evaluate_strategy_1", return_value=missed_bn),
            patch.object(live, "is_alert_already_sent", return_value=False),
            patch.object(live, "mark_day_as_audited"),
            patch("src.utils.git_sync.git_sync_pull"),
            patch.object(live, "send_trade_exit_alert", return_value=True) as exit_alert_mock,
            patch.object(live, "send_daily_summary_alert") as summary_mock,
        ):
            self.trader.run_eod_accounting()
            exit_alert_mock.assert_called_once()
            self.assertIn("EOD Reconciliation", exit_alert_mock.call_args.kwargs["exit_reason"])
            self.assertEqual(summary_mock.call_args.kwargs["trades_count"], 2)
            self.assertAlmostEqual(summary_mock.call_args.kwargs["daily_pnl"], -2903.33, places=2)

        # Canonical dedup rejects re-inserting same-day BankNIFTY under legacy Strategy 2 label
        journal.log_trade_to_journal(day, "Strategy 2: BankNIFTY 15M Directional Breakout", missed_bn)
        df_saved = pd.read_csv(journal.TRADE_JOURNAL_CSV)
        self.assertEqual(len(df_saved), 2)

    def test_git_sync_aborts_conflicted_rebase_and_daily_checker_no_telegram(self):
        from src.utils import git_sync
        import daily_result_checker as drc

        calls = []

        def fake_run(cmd, **kwargs):
            calls.append(cmd)
            m = Mock()
            if "rev-parse" in cmd:
                m.returncode = 0
            elif "diff" in cmd:
                m.returncode = 1
            elif "pull" in cmd and "--rebase" in cmd:
                m.returncode = 1  # simulate rebase conflict
            elif "commit" in cmd:
                m.returncode = 0
            elif "remote" in cmd:
                m.returncode = 0
                m.stdout = "cloud\n"
            else:
                m.returncode = 0
            return m

        with (
            patch.dict(os.environ, {"GITHUB_ACTIONS": "", "GITHUB_TOKEN": ""}, clear=False),
            patch.object(git_sync, "LIVE_STATE_FILES", [d for d in [os.path.join(self.work.name, "dummy.txt")] if not Path(d).write_text("x") or True]),
            patch("src.utils.git_sync.subprocess.run", side_effect=fake_run),
        ):
            # Ensure target file exists in work dir
            Path(os.path.join(self.work.name, "dummy.txt")).write_text("updated")
            res = git_sync.git_sync_push("test audit")
            self.assertFalse(res)
            self.assertTrue(any(c[:3] == ["git", "rebase", "--abort"] for c in calls))
            self.assertTrue(any(c[:3] == ["git", "reset", "--mixed"] for c in calls))

        # Verify daily_result_checker --no-telegram suppresses reconstructed trade exit alerts
        df_bn = pd.DataFrame({"timestamp": ["2026-12-07 09:15:00", "2026-12-07 15:15:00"], "close": [64100.0, 63900.0]})
        df_n = pd.DataFrame({"timestamp": ["2026-12-07 09:15:00", "2026-12-07 15:15:00"], "close": [25800.0, 25750.0]})
        bn_path = os.path.join(self.work.name, "data", "banknifty_1min_real.csv")
        n_path = os.path.join(self.work.name, "data", "nifty_1min_real.csv")
        df_bn.to_csv(bn_path, index=False)
        df_n.to_csv(n_path, index=False)
        reconciled_s1 = {
            "trade_occurred": True,
            "is_open": False,
            "symbol": "BANKNIFTY29DEC2661600PE",
            "strike": "BANKNIFTY29DEC2661600PE",
            "opt_type": "PE",
            "entry_time": "09:58:00",
            "exit_time": "15:15:00",
            "entry_p": 304.16,
            "exit_p": 242.03,
            "cost": 9124.80,
            "gross_pnl": -1863.90,
            "charges": 65.25,
            "net_pnl": -1929.15,
            "exit_reason": "EOD (15:15)",
            "data_feed": "Real Option Tick",
        }
        with (
            patch.object(drc, "CANDLE_FILE", n_path),
            patch.object(drc, "BANKNIFTY_CANDLE_FILE", bn_path),
            patch.object(drc, "TRADE_JOURNAL_CSV", os.path.join(self.work.name, "data", "trade_journal.csv")),
            patch.object(drc, "TRADE_JOURNAL_MD", os.path.join(self.work.name, "data", "trade_journal.md")),
            patch.object(drc, "get_smart_api", return_value=None),
            patch.object(drc, "sync_futures_candles", return_value=(pd.DataFrame(), None)),
            patch.object(drc, "evaluate_strategy_1", return_value=reconciled_s1),
            patch.object(drc, "evaluate_strategy_2", return_value={"status": "NO_SETUP", "trade_occurred": False}),
            patch("src.utils.git_sync.git_sync_pull", return_value=True),
            patch("src.utils.git_sync.git_sync_push", return_value=False),
            patch("src.notifications.notifier.send_trade_exit_alert") as drc_exit_alert,
            patch("sys.argv", ["daily_result_checker.py", "--date", "2026-12-07", "--no-telegram"]),
        ):
            import io
            from contextlib import redirect_stdout
            buf = io.StringIO()
            with redirect_stdout(buf):
                drc.run()
            drc_exit_alert.assert_not_called()
            dash_out = buf.getvalue()
            self.assertNotIn("Archived: Nifty 15M Breakout", dash_out)
            self.assertIn("INR 98,070.85", dash_out)


if __name__ == "__main__":
    unittest.main()
