"""
Live Market Paper Trading Bot for BankNIFTY & Nifty Options + Nifty Futures Trend Engine.
Portfolio Architecture:
Options Core (INR 100,000 Pool, INR 9,500 Cap/Trade):
1. Strategy 1: BankNIFTY 15M Directional Breakout (Trend-Aligned 100-pt OTM, SL -25%, TP +80%)
2. Strategy 2: Nifty 1M Pullback Option Scalper (Paper Only - Target +10%, SL -11.5%, 1-Loss Kill Switch)

Futures Core (Dedicated INR 3,50,000 Pool · Overnight Persistent):
F1. Futures F1: Nifty 15M SMA 10/30 Trend (2.0x ATR SL, RSI 50/50, Opposite-Cross Reversal)

Connects to Angel One SmartAPI to track Nifty Spot, BankNifty Spot, Options, and NIFTY Futures in real time.
Pushes instant alerts to Telegram and syncs data/trade_journal.csv, data/futures_journal.csv, and data/trade_journal.md.
"""

import os
import sys
import time
import math
import json
import argparse
import pandas as pd
import numpy as np
from datetime import date, datetime, timezone, timedelta, time as dtime
from typing import Optional
from dotenv import load_dotenv

try:
    from src.data.smartapi_client import SmartConnect
    import pyotp
except ImportError:
    SmartConnect = None

from src.features.greeks import black_scholes_price, compute_calendar_dte
from config import config, option_charges, futures_charges
from src.data.paper_depth import MarketDepth
from src.data.live_feed import LiveFeed
from src.data.session_feed import CandleFeed, audit_scan, entry_due
from src.final_e import FinalE, bid_value
from src.paper_books import LABEL, filename, card
from src.paper_execution import PaperBroker, apply_entry, close_record, paper_only, paused
from src.strategies.nifty_1m_scalper import evaluate_strategy_2
from src.strategies.nifty_futures_trend import step_futures_bars, _build_closed_trade_record
from src.strategies.portfolio_core import step_option_position_on_bars
from src.strategies.portfolio_p1_st_pm import evaluate_p1_entry
from src.strategies.portfolio_p2_ema_swing import evaluate_p2_entry
from src.strategies.portfolio_p3_ibs_swing import evaluate_p3_entry
from src.strategies.portfolio_p4_ampb_am import evaluate_p4_entry
from src.data.real_option_feed import get_real_only_candle_feed
from src.notifications.notifier import (
    send_telegram_alert,
    send_trade_entry_alert,
    send_trade_exit_alert,
    send_futures_entry_alert,
    send_futures_exit_alert,
    retry_pending_alerts,
    send_daily_summary_alert,
    is_alert_already_sent,
)
from src.notifications.telegram_interactive_bot import start_interactive_bot_daemon

from daily_result_checker import (
    evaluate_strategy_1,
    sync_and_update_candles,
    sync_futures_candles,
    CANDLE_FILE,
    BANKNIFTY_CANDLE_FILE,
    FUTURES_CANDLE_FILE,
)
from src.utils.journal_manager import (
    load_active_positions,
    save_active_positions,
    log_trade_to_journal,
    log_futures_trade_to_journal,
    load_futures_state,
    save_futures_state,
    get_futures_journal_path,
    refresh_markdown_journal,
    auto_catchup_missing_trading_days,
    mark_day_as_audited
)
from src.utils.git_sync import git_sync_push
from src.data.real_option_feed import (
    get_active_option_contract,
    get_active_futures_contract,
    fetch_real_option_candles,
    get_candle_feed,
    select_dynamic_affordable_strike
)

load_dotenv()

def get_ist_now() -> datetime:
    """Returns the current datetime in Indian Standard Time (IST, UTC+5:30) as a timezone-naive datetime."""
    return (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).replace(tzinfo=None)

def get_banknifty_dte(ist_now: datetime, target_date) -> float:
    """Calculates accurate DTE in years for BankNIFTY using real contract expiry from database."""
    target_dt = target_date if isinstance(target_date, datetime) else datetime.combine(target_date, dtime(15, 30))
    from src.data.real_option_feed import get_nearest_expiry_date
    exp_dt = get_nearest_expiry_date(target_dt.date(), "BANKNIFTY")
    days_ahead = max(0, (exp_dt - target_dt.date()).days)
    return max(0.001, float(days_ahead) / 365.25)

class LivePaperTrader:
    """
    Unified NIFTY Options Portfolio (P1-P4, INR 100,000 shared pool) + Futures (F1) Paper Trading Engine.
    Preserves legacy S1/S2 methods for backwards-compatible unit verification.
    """
    LEGACY_OPTION_KEYS = ("s1", "s2")
    PORTFOLIO_OPTION_KEYS = ("p1", "p2", "p3", "p4")
    OPTION_KEYS = ("s1", "s2", "p1", "p2", "p3", "p4")

    book = "A"
    shadow = None
    parallel = False
    notifications = None
    swing_exit_day = None

    def books(self):
        return (self, self.shadow) if self.shadow else (self,)

    risk = None

    def enable_final_e(self):
        paper_only()
        if self.target_strategy != "portfolio" or self.shadow or self.book not in ("A", "E"):
            raise ValueError("Final E requires a single portfolio")
        self.book = "E"
        self.parallel = True  # WebSocket minutes, bid buffer and 15:30 monitoring
        # Load checkpoint only AFTER standby refreshes the morning owner's commit.
        self.risk = None

    def _track_open(self, slot, pos):
        if self.parallel and pos and pos.get("entry_order"):
            self.broker.depth.track_open(pos["contract"]["token"])
            entry = pd.Timestamp(pos["entry_time"]).to_pydatetime()
            if isinstance(self.feed,LiveFeed):
                first = get_ist_now().replace(hour=9,minute=15,second=0,microsecond=0)
                entry = max(entry,first-timedelta(microseconds=1))
            self.buffered_from.setdefault(slot,entry)

    def __init__(self, target_strategy: str = "all", handoff_time: Optional[dtime] = None, max_runtime_mins: Optional[int] = None, *, book="A"):
        self.book = book
        self.journal_path = "data/" + filename("trade_journal.csv",book)
        self.position_path = "data/" + filename("active_positions.json",book)
        self.target_strategy = target_strategy.lower()
        self.handoff_time = handoff_time
        self.nine = None
        self.shift = None
        self.receipt = {}
        self.buffered_from = {}
        self.max_runtime_mins = max_runtime_mins
        self.loop_start_mono = None
        self.lot_size = config.LOT_SIZE
        self.bn_lot_size = config.BANKNIFTY_LOT_SIZE
        self.capital = config.INITIAL_CAPITAL
        paper_only()
        self.broker = None
        self.health_monitor = None
        self.feed = None
        self.last_scan = {}
        self.last_poll = None
        self.completed_poll = None
        self.replay_mode = False
        self.p3_entered_today_date = None

        self.smart_api = None
        self.auth_token = None
        self.feed_token = None

        # Real-time state machine tracking for live positions (Portfolio P1-P4 + Legacy S1-S2 + Overnight F1)
        self.active_positions = {
            "s1": None,
            "s2": None,
            "p1": None,
            "p2": None,
            "p3": None,
            "p4": None,
            "f1": None,
        }
        self.cooldown_until = {
            "s1": None,
            "s2": None,
        }
        self.daily_trade_count = {
            "s1": 0,
            "s2": 0,
            "p1": 0,
            "p2": 0,
            "p3": 0,
            "p4": 0,
        }
        self.daily_loss_count = {
            "s2": 0,
        }

    def _active_option_count(self) -> int:
        return sum(1 for k in self.OPTION_KEYS if self.active_positions.get(k) is not None)

    def _deployed_option_capital(self) -> float:
        return sum(
            float(self.active_positions[k].get("reserve", self.active_positions[k].get("cost", 0.0)))
            for k in self.OPTION_KEYS
            if self.active_positions.get(k) is not None
        )

    def _available_option_equity(self) -> float:
        """Computes live option equity pool starting from config.INITIAL_CAPITAL plus closed portfolio net PnL."""
        equity = float(self.capital)
        if os.path.exists(self.journal_path):
            try:
                df_j = pd.read_csv(self.journal_path)
                if not df_j.empty and "strategy" in df_j.columns and "net_pnl" in df_j.columns:
                    p_mask = df_j["strategy"].astype(str).str.startswith("Portfolio P")
                    if "record_type" in df_j:
                        p_mask &= df_j["record_type"].eq("forward_paper")
                    profits = pd.to_numeric(df_j.loc[p_mask, "net_pnl"], errors="raise")
                    if not np.isfinite(profits).all():
                        raise ValueError("Invalid portfolio P&L")
                    equity += float(profits.sum())
                    if self.book in ("B", "E") and self.broker:
                        now = get_ist_now()
                        closed_now = (p_mask & df_j["date"].eq(str(now.date()))
                                      & df_j["exit_time"].str.startswith(now.strftime("%H:%M")))
                        for _,row in df_j[closed_now].iterrows():
                            from src.paper_execution import position_lots, option_fees
                            n = 1 if pd.isna(row.get("lots")) else position_lots(row)
                            equity -= max(0.,float(row["capital_used"])+float(row["net_pnl"])
                                          +option_fees(float(row["capital_used"]),0,str(row["entry_date"]),n))
            except Exception:
                if self.broker:
                    raise RuntimeError("Cannot reconcile option equity")
        return equity

    def connect_upstox(self):
        from src.data.upstox_primary import UpstoxReader
        from src.data.real_option_feed import start_discovery
        from src.nine import tokens
        paper_only()
        if self.book!="E" or os.getenv("NFOP_NINE")!="1":
            raise RuntimeError("Upstox requires unified paper mode")
        session = bool(os.getenv("NFOP_SESSION"))
        def notify(text):
            if session and not getattr(self,"standby_only",False):
                return send_telegram_alert(text)
            print("[DATA] Standby status recorded locally")
        reader = UpstoxReader(notify)
        depth = MarketDepth(reader,live=True)
        self.smart_api = reader
        self.broker = PaperBroker(depth,now=get_ist_now)
        self.feed = LiveFeed(depth,CANDLE_FILE,get_ist_now)
        for token in tokens():
            depth.track_open(token)
            # The first F1 print can arrive before contract discovery or Nine.
            if reader.symbols.get(str(token),"").endswith("FUT"):
                depth.watch_priority(token)
        self._buffer_overnight()
        reader.start(depth)
        def warm():
            reader.directory()
            self._warm_depth(get_ist_now().date())
        if session:
            start_discovery(depth.stop,notify,warm)
        else:
            warm()
        if not depth.connected.wait(40 if reader.reserve else 25):
            depth.close()
            self.broker = None
            raise RuntimeError("Paper market data WebSocket not connected")
        if session:
            try:
                self.feed.preflight(reader,get_ist_now())
            except Exception as exc:
                print("[Upstox] Prior history unavailable",type(exc).__name__)
        print("[PAPER] Market data connected:", "Angel One" if reader.reserve and reader.reserve.active else "Upstox")
        return True

    def connect_angel_one(self) -> bool:
        # Legacy entry point shared by initial startup and the standby lane.
        if os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX":
            return self.connect_upstox()
        api_key = os.getenv("ANGEL_API_KEY")
        client_code = os.getenv("ANGEL_CLIENT_CODE")
        pin = os.getenv("ANGEL_PASSWORD") or os.getenv("ANGEL_PIN") or os.getenv("ANGEI_PASSWORD")
        totp_secret = os.getenv("ANGEL_TOTP_SECRET")

        if not all([api_key, client_code, pin, totp_secret]):
            print("[INFO] Angel One credentials not fully configured in .env. Running in offline/simulation mode.")
            return False

        import time as time_lib
        for attempt in range(3):
            try:
                self.smart_api = SmartConnect(api_key=api_key, timeout=5 if self.target_strategy == "portfolio" else 30)
                # Allow additional connection time only during authentication.
                if attempt and self.target_strategy == "portfolio":
                    self.smart_api.timeout = 12
                totp = pyotp.TOTP(totp_secret).now()
                data = self.smart_api.generateSession(client_code, pin, totp)
                if self.target_strategy == "portfolio":
                    self.smart_api.timeout = 5
                if data and data.get("status"):
                    if self.target_strategy in ("all","options","portfolio","p1","p2","p3","p4"):
                        depth = MarketDepth(self.smart_api, live=self.book == "E")
                        self.broker = PaperBroker(depth, now=get_ist_now)
                        self.feed = (LiveFeed(depth,CANDLE_FILE,get_ist_now) if depth.live
                                     else CandleFeed(self.smart_api, now=get_ist_now))
                        self.feed.depth = depth
                        if depth.live:
                            if depth.growth_minutes:
                                from src.nine import tokens
                                for token in tokens():depth.track_open(token)
                            if depth.growth_minutes or self.shift or get_ist_now().time() < dtime(9,15):
                                self._buffer_overnight()
                        depth.start(api_key, client_code, data["data"]["jwtToken"], data["data"]["feedToken"])
                        if depth.live:
                            if os.getenv("NFOP_SESSION"):
                                from src.data.real_option_feed import start_discovery
                                start_discovery(depth.stop, send_telegram_alert,
                                                lambda: self._warm_depth(get_ist_now().date()))
                            try:
                                self.feed.preflight(self.smart_api,get_ist_now())
                            except Exception as exc:
                                print("[WS] Prior history unavailable",type(exc).__name__)
                            self._warm_depth(get_ist_now().date())
                    print("[SUCCESS] Connected to Angel One market data. PAPER only.")
                    return True
                elif data and "exceeding access rate" in str(data):
                    time_lib.sleep(1.5)
                else:
                    if attempt == 2:
                        print(f"[WARN] Angel One login failed: {data.get('message', 'Unknown error')}")
            except Exception as e:
                if attempt < 2:
                    time_lib.sleep(1.5)
                else:
                    print("[ERROR] Angel One connection error:", type(e).__name__)
        return False

    def get_nifty_spot_price(self) -> float:
        if isinstance(self.feed,LiveFeed):
            return self.feed.index_price()
        """Fetches live Nifty 50 spot price from Angel One LTP."""
        if self.smart_api:
            try:
                ltp_data = self.smart_api.ltpData("NSE", "Nifty 50", "99926000")
                if ltp_data and ltp_data.get("status"):
                    return float(ltp_data["data"]["ltp"])
            except Exception:
                pass
        return 24800.0

    def get_banknifty_spot_price(self) -> float:
        """Fetches live BankNIFTY spot price from Angel One LTP."""
        if self.smart_api:
            try:
                ltp_data = self.smart_api.ltpData("NSE", "Nifty Bank", "99926009")
                if ltp_data and ltp_data.get("status"):
                    return float(ltp_data["data"]["ltp"])
            except Exception:
                pass
        return 55000.0

    def _session_cutoff(self):
        # Entry/square-off rules stay unchanged. Swing stops and pending exits
        # still need live monitoring after the intraday square-off minute.
        if self.parallel:
            return dtime(15,30)
        return dtime(15,16) if config.PORTFOLIO_ENABLED else dtime(15,5)

    def is_market_open_now(self) -> bool:
        """Checks if current time is within live NSE trading hours (Mon-Fri 09:15 - 15:16/15:05 IST, non-holiday)."""
        now = get_ist_now()
        if now.weekday() in [5, 6]:  # Saturday or Sunday
            return False
        from src.utils.market_calendar import is_nse_holiday
        if is_nse_holiday(now.date()):
            return False
        cutoff = self._session_cutoff()
        return dtime(9, 15) <= now.time() < cutoff

    def wait_for_market_open(self):
        """If started before 09:15 AM IST on a weekday, waits until 09:15:00 IST."""
        now = get_ist_now()
        if now.weekday() in [5, 6]:
            return False
        if now.time() < dtime(9, 15):
            open_time = datetime(now.year, now.month, now.day, 9, 15, 0)
            now_naive = datetime(now.year, now.month, now.day, now.hour, now.minute, now.second)
            wait_secs = (open_time - now_naive).total_seconds()
            if 0 < wait_secs <= 3600:
                print(f"\n[PRE-MARKET STANDBY] Bot initialized early at {now.strftime('%I:%M:%S %p')} IST.")
                print(f"Waiting {int(wait_secs)} seconds until NSE market opens at 09:15:00 AM IST...")
                if os.getenv("NFOP_NINE")!="1":
                    send_telegram_alert(
                        f"⏳ {'Nine' if os.getenv('NFOP_NINE')=='1' else 'Final E'} · PAPER · {now:%d %b %H:%M} IST\n"
                        "🕘 Standing by for 09:15 · Real orders disabled",
                        alert_key=f"PREMARKET:{now.date()}"
                    )
                # Telegram delivery can take seconds. Recalculate the actual wait.
                time.sleep(max(0., (open_time-get_ist_now()).total_seconds()))
                return True
        return False

    def save_active_positions(self):
        """Persists in-flight open positions to data/active_positions.json for crash resilience."""
        data_to_save = {}
        for s_key, pos in self.active_positions.items():
            if pos is not None:
                p_copy = dict(pos)
                if "entry_time" in p_copy and hasattr(p_copy["entry_time"], "isoformat"):
                    p_copy["entry_time"] = p_copy["entry_time"].isoformat()
                if "c_ce" in p_copy and isinstance(p_copy["c_ce"], dict):
                    p_copy["c_ce"] = {k: str(v) for k, v in p_copy["c_ce"].items() if k in ["token", "symbol"]}
                if "c_pe" in p_copy and isinstance(p_copy["c_pe"], dict):
                    p_copy["c_pe"] = {k: str(v) for k, v in p_copy["c_pe"].items() if k in ["token", "symbol"]}
                if "c_opt" in p_copy and isinstance(p_copy["c_opt"], dict):
                    p_copy["c_opt"] = {k: str(v) for k, v in p_copy["c_opt"].items() if k in ["token", "symbol", "expiry"]}
                if "contract" in p_copy and isinstance(p_copy["contract"], dict):
                    keep_keys = ["token", "symbol", "expiry", "expiry_date", "exch_seg", "lotsize"]
                    p_copy["contract"] = {k: str(v) for k, v in p_copy["contract"].items() if k in keep_keys}
                data_to_save[s_key] = p_copy
        os.makedirs("data", exist_ok=True)
        try:
            with open(self.position_path + ".tmp", "w", encoding="utf-8") as f:
                json.dump(data_to_save, f, indent=2, default=str)
            os.replace(self.position_path + ".tmp", self.position_path)
        except Exception as e:
            if self.broker:
                raise RuntimeError("Cannot persist paper order state") from e
            print(f"[WARN] Failed to save active positions: {e}")

    def capture_depth(self, pos, side):
        contracts = [pos.get("contract")] if pos.get("contract") else [pos.get("c_ce"), pos.get("c_pe")]
        tokens = [str(c["token"]) for c in contracts if c and c.get("token")]
        snapshot = {"observed_at": get_ist_now().isoformat(), "side": side, "quotes": {}}
        if tokens and self.smart_api and not isinstance(self.feed,LiveFeed):
            try:
                response = self.smart_api.getMarketData("FULL", {"NFO": tokens})
                for quote in (response.get("data") or {}).get("fetched", []):
                    book = (quote.get("depth") or {}).get("sell" if side == "ask" else "buy") or []
                    if book and float(book[0]["price"]) > 0:
                        snapshot["quotes"][quote["symbolToken"]] = book[0]["price"]
            except Exception:
                pass
        snapshot["observed_at"] = get_ist_now().isoformat()
        return snapshot

    def on_trade_entry(self, s_key: str, s_name: str, pos: dict):
        """Called immediately upon trade entry: updates active positions, journal, and pushes to git."""
        if not pos.get("entry_order"):
            pos["entry_depth"] = self.capture_depth(pos, "ask")
        pos["strategy_name"] = s_name
        self.active_positions[s_key] = pos
        if s_key not in ("p1", "p2", "p3", "p4"):
            self.daily_trade_count[s_key] += 1
        self.save_active_positions()
        try:
            if self.book in ("A", "E"):
                refresh_markdown_journal()
        except Exception as e:
            print(f"[WARN] Failed to refresh markdown journal: {e}")
        sym_str = pos.get("strike") or pos.get("symbol") or f"{pos.get('ce_symbol', '')} + {pos.get('pe_symbol', '')}"
        print(f"[PAPER {self.book}] [ENTRY] Active trade saved for {s_name} ({sym_str})")
        try:
            git_sync_push(f"Auto-Journal {self.book}: 🟢 Entry {s_name} ({sym_str})")
        except Exception as e:
            print(f"[WARN] Non-blocking git push deferred: {e}")

    def on_trade_exit(self, s_key: str, s_name: str, tr_log: dict):
        """Called immediately upon trade exit: clears active position, appends to journal, and pushes to git."""
        pos = self.active_positions.get(s_key) or {}
        tr_log["signal_time"] = pos.get("signal_time", pos.get("entry_time", ""))
        tr_log["entry_alert_accepted"] = pos.get("entry_alert_accepted")
        tr_log["entry_depth"] = pos.get("entry_depth")
        if not tr_log.get("exit_depth"):
            tr_log["exit_depth"] = self.capture_depth(pos, "bid")
        # Compare a single-leg alert pair only when both API sends succeeded and
        # the same instrument has visible quotes on both sides. Depth is a
        # sampled price and does not establish a broker fill.
        contract = pos.get("contract") or {}
        token = str(contract.get("token", ""))
        ask = (pos.get("entry_depth") or {}).get("quotes", {}).get(token)
        bid = tr_log["exit_depth"]["quotes"].get(token)
        if not pos.get("entry_order") and ask and bid and pos.get("entry_alert_accepted") and tr_log.get("exit_alert_accepted"):
            qty = self.bn_lot_size if s_key == "s1" else self.lot_size
            buy_value, sell_value = float(ask) * qty, float(bid) * qty
            tr_log["quoted_net_pnl"] = round(sell_value - buy_value
                                             - option_charges(buy_value, sell_value, tr_log["date"]), 2)
        tr_log["record_type"] = "forward_paper"
        try:
            if self.book in ("B", "E"):
                if not pos.get("entry_order") or not tr_log.get("exit_order_id"):
                    raise ValueError("Paper journal requires two paper fills")
                log_trade_to_journal(tr_log["date"], s_name, tr_log, book=self.book)
                if s_key in ("p2","p3"):
                    self.swing_exit_day = datetime.fromisoformat(str(tr_log["date"])).date()
            else:
                log_trade_to_journal(tr_log["date"], s_name, tr_log)
            self.active_positions[s_key] = None
            self.save_active_positions()
            if self.risk:
                self.risk.refresh(self, get_ist_now())
            if self.book in ("A", "E"):
                refresh_markdown_journal()
        except Exception as e:
            raise RuntimeError("Could not persist the closed paper trade") from e
        net_val = float(tr_log.get("net_pnl", 0.0))
        print(f"[PAPER {self.book}] [EXIT] Trade exit logged in {self.journal_path} for {s_name} [PnL: INR {net_val:+.2f}]")
        try:
            git_sync_push(f"Auto-Journal {self.book}: 🔴 Exit {s_name} [PnL: INR {net_val:+.2f}]")
        except Exception as e:
            print(f"[WARN] Non-blocking git push deferred: {e}")

    def on_futures_entry(self, pos: dict):
        """Persists overnight Futures F1 entry, captures depth, updates markdown, and pushes to git."""
        pos["entry_depth"] = self.capture_depth(pos, "bid" if pos.get("direction") == "SHORT" else "ask")
        pos["strategy_name"] = config.F1_STRATEGY_NAME
        self.active_positions["f1"] = pos
        self.save_active_positions()
        try:
            refresh_markdown_journal()
        except Exception as e:
            print(f"[WARN] Failed to refresh markdown journal: {e}")
        sym_str = pos.get("symbol", "NIFTYFUT")
        direction = pos.get("direction", pos.get("opt_type", "LONG"))
        print(f"[FUTURES JOURNAL] [ENTRY] {direction} {sym_str} @ INR {float(pos.get('entry_p', 0)):,.2f}")
        try:
            git_sync_push(f"Auto-Journal: ⚡ Futures Entry {direction} {sym_str}")
        except Exception as e:
            print(f"[WARN] Non-blocking git push deferred: {e}")

    def on_futures_exit(self, tr_log: dict):
        """Persists closed Futures F1 trade to data/futures_journal.csv, clears slot, and pushes to git."""
        pos = self.active_positions.get("f1") or {}
        tr_log["signal_time"] = pos.get("signal_time", tr_log.get("signal_time", ""))
        tr_log["entry_alert_accepted"] = pos.get("entry_alert_accepted")
        tr_log["entry_depth"] = pos.get("entry_depth")
        tr_log["exit_depth"] = self.capture_depth(pos, "ask" if tr_log["direction"] == "SHORT" else "bid")
        contract = pos.get("contract") or {}
        token = str(contract.get("token", ""))
        entry_quote = (pos.get("entry_depth") or {}).get("quotes", {}).get(token)
        exit_quote = tr_log["exit_depth"]["quotes"].get(token)
        expected_side = "bid" if tr_log["direction"] == "SHORT" else "ask"
        if (pos.get("entry_depth") or {}).get("side") == expected_side and entry_quote and exit_quote and pos.get("entry_alert_accepted") and tr_log.get("exit_alert_accepted"):
            qty = int(tr_log.get("lot_size", config.LOT_SIZE)) * int(tr_log.get("lots", config.FUTURES_LOTS))
            direction = str(tr_log.get("direction", "LONG")).upper()
            if direction == "LONG":
                buy_v, sell_v = float(entry_quote) * qty, float(exit_quote) * qty
            else:
                sell_v, buy_v = float(entry_quote) * qty, float(exit_quote) * qty
            tr_log["quoted_net_pnl"] = round(
                sell_v - buy_v - futures_charges(buy_v, sell_v, tr_log["entry_date"] if direction == "SHORT" else tr_log["date"], lots=int(tr_log.get("lots", 1))),
                2,
            )
        tr_log["record_type"] = "forward_paper"
        try:
            log_futures_trade_to_journal(tr_log)
            self.active_positions["f1"] = None
            self.save_active_positions()
            refresh_markdown_journal()
        except Exception as e:
            raise RuntimeError("Could not persist the closed futures trade") from e
        net_val = float(tr_log.get("net_pnl", 0.0))
        print(f"[FUTURES JOURNAL] [EXIT] {tr_log.get('direction')} {tr_log.get('symbol')} [PnL: INR {net_val:+.2f}]")
        try:
            git_sync_push(f"Auto-Journal: ⚡ Futures Exit {tr_log.get('direction')} [PnL: INR {net_val:+.2f}]")
        except Exception as e:
            print(f"[WARN] Non-blocking git push deferred: {e}")

    def load_active_positions(self, today_date):
        """Loads today's open Option positions plus any overnight persistent Futures F1 position."""
        pos_file = self.position_path
        if os.path.exists(pos_file):
            try:
                with open(pos_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                for s_key, p in data.items():
                    if p and (p.get("book","A") != self.book or
                              (self.book in ("B", "E") and not p.get("entry_order"))):
                        raise RuntimeError("Invalid paper account in checkpoint")
                    if p and self.book=="E" and os.getenv("NFOP_NINE")=="1":
                        from src.paper_execution import validate_open_fill
                        if s_key not in ("p1","p2","p3","p4") or p.get("slot_key") != s_key:
                            raise ValueError("Unexpected unified position")
                        validate_open_fill(p)
                    if s_key in self.active_positions and p:
                        if "entry_time" in p and isinstance(p["entry_time"], str):
                            p["entry_time"] = datetime.fromisoformat(p["entry_time"].replace("Z", ""))
                        if "entry_time" in p and hasattr(p["entry_time"], "tzinfo") and p["entry_time"].tzinfo is not None:
                            p["entry_time"] = p["entry_time"].replace(tzinfo=None)
                        is_fut = (s_key == "f1") or (p.get("instrument_type") == "FUTURES")
                        is_opt_swing = p.get("instrument_type") == "OPT_SWING"
                        if is_fut or is_opt_swing or p.get("entry_order") or (p.get("entry_time") and p["entry_time"].date() == today_date):
                            self.active_positions[s_key] = p
                            if s_key == "p3" and p.get("entry_time") and p["entry_time"].date() == today_date:
                                self.p3_entered_today_date = today_date
                            tag = "OVERNIGHT Futures" if is_fut else ("OVERNIGHT Option Swing" if is_opt_swing else "in-flight")
                            print(f"[RECOVERY] Restored {tag} position for {s_key} entered at {p.get('entry_time')}")
            except Exception as e:
                if self.broker or (self.book=="E" and os.getenv("NFOP_NINE")=="1"):
                    raise RuntimeError("Cannot restore paper positions") from e
                print(f"[WARN] Failed to load active positions: {e}")

    def init_today_state(self, today_date):
        """Initializes position tracking and synchronizes with existing journal entries today."""
        self.p3_entered_today_date = None
        self.active_positions = {
            "s1": None,
            "s2": None,
            "p1": None,
            "p2": None,
            "p3": None,
            "p4": None,
            "f1": None,
        }
        self.cooldown_until = {
            "s1": None,
            "s2": None,
        }
        self.daily_trade_count = {
            "s1": 0,
            "s2": 0,
            "p1": 0,
            "p2": 0,
            "p3": 0,
            "p4": 0,
        }
        self.daily_loss_count = {
            "s2": 0,
        }
        if os.path.exists(self.journal_path):
            try:
                df_j = pd.read_csv(self.journal_path)
                if not df_j.empty and "date" in df_j.columns and "strategy" in df_j.columns:
                    today_j = df_j[df_j["date"].astype(str) == str(today_date)]
                    if self.book=="E" and "record_type" in today_j:
                        today_j=today_j[today_j["record_type"]=="forward_paper"]
                    for _, row in today_j.iterrows():
                        s_name = str(row["strategy"])
                        s_name_l = s_name.lower()
                        strategy_key = None
                        if "portfolio p1" in s_name_l or "afternoon supertrend" in s_name_l:
                            strategy_key = "p1"
                        elif "portfolio p2" in s_name_l or "ema20 swing" in s_name_l:
                            strategy_key = "p2"
                        elif "portfolio p3" in s_name_l or "ibs swing" in s_name_l:
                            strategy_key = "p3"
                        elif "portfolio p4" in s_name_l or "pullback-reclaim" in s_name_l:
                            strategy_key = "p4"
                        elif "bank" in s_name_l:
                            strategy_key = "s1"
                        elif "pullback" in s_name_l or "scalp" in s_name_l or "1m" in s_name_l or "strategy 2" in s_name_l or "strategy 3" in s_name_l:
                            strategy_key = "s2"
                        elif "strategy 1" in s_name_l and "nifty 15m" not in s_name_l:
                            strategy_key = "s1"

                        if strategy_key:
                            if self.book in ("B", "E") and strategy_key in ("p2","p3") and row.get("record_type") == "forward_paper":
                                self.swing_exit_day = today_date
                            if (pd.notna(row.get("order_id")) and str(row.get("entry_date")) != str(today_date)):
                                continue
                            if strategy_key == "p3":
                                e_date_s = str(row.get("entry_date", "") or "").strip()
                                if e_date_s and e_date_s != "nan":
                                    if e_date_s == str(today_date):
                                        self.p3_entered_today_date = today_date
                                else:
                                    et_s = str(row.get("entry_time", ""))
                                    xt_s = str(row.get("exit_time", ""))
                                    if et_s >= "14:55:00" and xt_s >= et_s and xt_s <= "15:29:59":
                                        self.p3_entered_today_date = today_date
                            if strategy_key in self.cooldown_until:
                                exited = pd.to_datetime(f"{today_date} {row.get('exit_time', '')}", errors="coerce")
                                if not pd.isna(exited):
                                    minutes = {"s1": 30, "s2": config.S2_COOLDOWN_MINS}[strategy_key]
                                    until = exited.to_pydatetime() + timedelta(minutes=minutes)
                                    self.cooldown_until[strategy_key] = max(until, self.cooldown_until[strategy_key] or until)
                            self.daily_trade_count[strategy_key] += 1
                            if strategy_key == "s2" and float(row.get("net_pnl", 0.0)) <= 0:
                                self.daily_loss_count["s2"] += 1
            except Exception:
                if self.broker:
                    raise RuntimeError("Cannot restore daily paper counters")
        if self.parallel and not (os.path.isfile(self.position_path) and os.path.isfile(self.journal_path)):
            raise RuntimeError(f"Missing paper state for {self.book}")
        if self.book == "E":
            self.risk = FinalE()
            self.risk_checkpoint = self.risk.checkpoint()
        self.load_active_positions(today_date)
        for key, position in self.active_positions.items():
            if position and key in self.daily_trade_count:
                if position.get("entry_order") and position["entry_time"].date() != today_date:
                    continue
                self.daily_trade_count[key] += 1

    def process_live_strategy_1(self, df_bn: pd.DataFrame, today_date, ist_now, bn_spot: float):
        """Real-time live position tracking and entry engine for Strategy 1: BankNIFTY 15M Directional Breakout."""
        pos = self.active_positions["s1"]

        if pos is not None:
            c_opt = pos.get("contract")
            cur_p = pos["entry_p"]
            high_p = pos.get("high_p", cur_p)
            low_p = pos.get("low_p", cur_p)

            # 1. Priority 1: Instant live LTP from Angel One SmartAPI
            live_p_found = False
            if self.smart_api and c_opt and c_opt.get("token"):
                try:
                    ltp_res = self.smart_api.ltpData(c_opt.get("exch_seg", "NFO"), c_opt["symbol"], str(c_opt["token"]))
                    if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                        cur_p = round(float(ltp_res["data"]["ltp"]), 2)
                        high_p = max(high_p, cur_p)
                        low_p = min(low_p, cur_p)
                        pos["high_p"] = high_p
                        pos["low_p"] = low_p
                        live_p_found = True
                except Exception:
                    pass

            exit_triggered = False
            exit_p = cur_p
            exit_reason = ""

            trig_pct = getattr(config, "S1_TRAIL_TRIGGER_PCT", 0.50)
            floor_pct = getattr(config, "S1_TRAIL_FLOOR_PCT", 0.10)
            trig_p = round(pos["entry_p"] * (1.0 + trig_pct), 2)
            floor_p = round(pos["entry_p"] * (1.0 + floor_pct), 2)

            # Check candle sequence first (chronological order without lookahead bias)
            if self.smart_api and c_opt:
                df_opt = fetch_real_option_candles(self.smart_api, c_opt, pos["entry_time"], ist_now)
                if not df_opt.empty:
                    df_opt = df_opt[(df_opt.index > pos["entry_time"]) & (df_opt.index < pd.Timestamp(ist_now).floor("min"))]
                    cursor = pos.get("last_option_bar")
                    if cursor:
                        df_opt = df_opt[df_opt.index > pd.Timestamp(cursor)]
                    elif pos.get("trailed"):
                        # Older persisted positions have no cursor for the armed floor.
                        pos["last_option_bar"] = pd.Timestamp(ist_now).floor("min").isoformat()
                        self.save_active_positions()
                        df_opt = df_opt.iloc[0:0]
                    for bar_time, c_row in df_opt.iterrows():
                        # Strict risk-first: check Stop Loss before Target on each candle
                        if float(c_row["low"]) <= pos["sl_p"]:
                            exit_triggered = True
                            exit_p = round(pos["sl_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                            exit_reason = f"Profit Floor Hit (+{int(floor_pct * 100)}%)" if pos.get("trailed", False) else f"SL Hit (-{int(config.S1_SL_PCT * 100)}%)"
                            break
                        elif float(c_row["high"]) >= pos["target_p"]:
                            exit_triggered = True
                            exit_p = round(pos["target_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                            exit_reason = f"Target Hit (+{int(config.S1_TARGET_PCT * 100)}%)"
                            break
                        pos["last_option_bar"] = bar_time.isoformat()
                        if not pos.get("trailed") and float(c_row["high"]) >= trig_p:
                            pos["trailed"] = True
                            pos["sl_p"] = floor_p
                    if not df_opt.empty and not exit_triggered:
                        self.save_active_positions()
                    if not exit_triggered and not live_p_found and not df_opt.empty:
                        cur_p = float(df_opt.iloc[-1]["close"])
                        live_p_found = True

            # If no candle triggered, check latest real-time tick (LTP) or BSM fallback
            if not exit_triggered:
                if not live_p_found:
                    dte = max(1e-4, get_banknifty_dte(ist_now, today_date))
                    from src.banknifty.banknifty_das import bs_price
                    cur_p = bs_price(bn_spot, pos["strike"], dte, pos["opt_type"], sigma=0.18)

                # Dynamic Return Floor Lock on live tick
                if not pos.get("trailed", False) and cur_p >= trig_p:
                    pos["trailed"] = True
                    pos["sl_p"] = max(pos["sl_p"], floor_p)
                    pos["last_option_bar"] = pd.Timestamp(ist_now).floor("min").isoformat()
                    self.save_active_positions()

                if cur_p <= pos["sl_p"]:
                    exit_triggered = True
                    exit_p = round(pos["sl_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                    exit_reason = f"Profit Floor Hit (+{int(floor_pct * 100)}%)" if pos.get("trailed", False) else f"SL Hit (-{int(config.S1_SL_PCT * 100)}%)"
                elif cur_p >= pos["target_p"]:
                    exit_triggered = True
                    exit_p = round(pos["target_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                    exit_reason = f"Target Hit (+{int(config.S1_TARGET_PCT * 100)}%)"
                elif ist_now.time() >= dtime(15, 5):
                    exit_triggered = True
                    exit_p = round(cur_p * (1.0 - config.SLIPPAGE_PCT), 2)
                    exit_reason = "EOD Squareoff (15:05)"

            if exit_triggered:
                gross = (exit_p - pos["entry_p"]) * self.bn_lot_size
                charges = option_charges(pos["entry_p"] * self.bn_lot_size, exit_p * self.bn_lot_size, today_date)
                net = round(gross - charges, 2)

                tr_log = {
                    "date": str(today_date),
                    "strategy": "Strategy 1: BankNIFTY 15M Directional Breakout",
                    "leg": pos["opt_type"],
                    "strike": pos["symbol"],
                    "entry_time": pos["entry_time"].strftime("%H:%M:%S") if hasattr(pos["entry_time"], "strftime") else str(pos["entry_time"]),
                    "exit_time": ist_now.strftime("%H:%M:%S"),
                    "entry_p": pos["entry_p"],
                    "exit_p": exit_p,
                    "cost": pos["cost"],
                    "capital_used": pos["cost"],
                    "gross_pnl": round(gross, 2),
                    "charges": charges,
                    "net_pnl": net,
                    "exit_reason": exit_reason,
                    "data_feed": pos.get("data_feed", "Angel One Real Traded")
                }
                try:
                    tr_log["exit_alert_accepted"] = send_trade_exit_alert(
                        strategy="Strategy 1: BankNIFTY 15M Directional Breakout",
                        exit_reason=exit_reason,
                        gross_pnl=round(gross, 2),
                        charges=charges,
                        net_pnl=net,
                        details=f"{pos['symbol']} | Entry: ₹{pos['entry_p']:.2f} -> Exit: ₹{exit_p:.2f}",
                        time_str=ist_now.strftime("%H:%M:%S"),
                        date_str=str(today_date),
                        entry_time=str(tr_log["entry_time"]),
                        strike=str(pos["symbol"])
                    )
                except Exception as e:
                    print(f"[WARN] Failed to send S1 exit alert: {e}")
                self.on_trade_exit("s1", "Strategy 1: BankNIFTY 15M Directional Breakout", tr_log)
                self.cooldown_until["s1"] = ist_now + timedelta(minutes=30)
                return

        else:
            if not config.S1_ENABLED:
                return
            if self._active_option_count() >= config.MAX_CONCURRENT_POSITIONS:
                return
            if self.daily_trade_count["s1"] >= 1:
                return
            if self.cooldown_until["s1"] and ist_now < self.cooldown_until["s1"]:
                return
            s1_cut_h, s1_cut_m = map(int, getattr(config, "S1_ENTRY_CUTOFF", "13:00").split(":"))
            if ist_now.time() < dtime(9, 30) or ist_now.time() > dtime(s1_cut_h, s1_cut_m):
                return
            if df_bn.empty:
                return

            df = df_bn.copy()
            df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
            df = df.sort_values("timestamp")
            df["ema_20"] = df["close"].ewm(span=20, adjust=False).mean()
            day_df = df[df["timestamp"].dt.date == today_date].sort_values("timestamp")
            if len(day_df) < 15:
                return

            box15 = day_df[(day_df["timestamp"].dt.time >= dtime(9, 15)) & (day_df["timestamp"].dt.time <= dtime(9, 30))]
            if len(box15) < 8:
                return

            box_h = float(box15["high"].max())
            box_l = float(box15["low"].min())
            open_p = float(box15["close"].iloc[0])
            b_rng = box_h - box_l
            b_pct = (b_rng / open_p) * 100.0
            if b_pct > config.S1_MAX_BOX_PCT:
                return
            u_trig = box_h + config.S1_BUFFER_PTS
            l_trig = box_l - config.S1_BUFFER_PTS

            post_bars = day_df[(day_df["timestamp"].dt.time > dtime(9, 30)) & (day_df["timestamp"].dt.time <= dtime(s1_cut_h, s1_cut_m))]
            if post_bars.empty:
                return

            breakout_bar = None
            opt_type = None
            for _, b_row in post_bars.iterrows():
                b_c = float(b_row["close"])
                b_ema = float(b_row["ema_20"])
                if b_c >= u_trig and (not config.S1_USE_EMA_TREND or b_c > b_ema):
                    breakout_bar = b_row
                    opt_type = "CE"
                    break
                elif b_c <= l_trig and (not config.S1_USE_EMA_TREND or b_c < b_ema):
                    breakout_bar = b_row
                    opt_type = "PE"
                    break

            if breakout_bar is None:
                return

            c = float(breakout_bar["close"])
            candle_ts = pd.to_datetime(breakout_bar["timestamp"]).to_pydatetime()
            # Allow up to 5 minutes grace for Angel One candle publication lag and strike scan latency
            if ist_now - candle_ts > timedelta(minutes=5):
                return
            atm = int(round(c / 100.0) * 100)
            dte_y = max(1e-4, get_banknifty_dte(candle_ts, today_date))

            # Dynamic strike scan for affordable BankNifty contract (matching full 7000-pt OTM depth)
            offsets = list(range(config.S1_OTM_OFFSET, 7100, 100))
            chosen_strike = None
            chosen_c_opt = None
            chosen_p = None
            chosen_cost = None
            chosen_feed = "Mathematical (BSM)"

            for off in offsets:
                cand_k = (atm + off) if opt_type == "CE" else (atm - off)
                cand_opt = get_active_option_contract(today_date, cand_k, opt_type, underlying="BANKNIFTY") if self.smart_api else None
                cand_p = None
                cand_feed = "Mathematical (BSM)"

                if self.smart_api and cand_opt and cand_opt.get("token"):
                    for ltp_attempt in range(2):
                        try:
                            time.sleep(0.18)
                            ltp_res = self.smart_api.ltpData(cand_opt.get("exch_seg", "NFO"), cand_opt["symbol"], str(cand_opt["token"]))
                            if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                                cand_p = round(float(ltp_res["data"]["ltp"]) * (1.0 + config.SLIPPAGE_PCT), 2)
                                cand_feed = f"Angel One Real Traded LTP ({cand_opt['symbol']})"
                                break
                            if ltp_res and "exceeding access rate" in str(ltp_res) and ltp_attempt == 0:
                                time.sleep(1.0)
                                continue
                            break
                        except Exception as e:
                            if "exceeding access rate" in str(e) and ltp_attempt == 0:
                                time.sleep(1.0)
                                continue
                            break

                if cand_p is None and self.smart_api and cand_opt:
                    df_o = fetch_real_option_candles(self.smart_api, cand_opt, candle_ts - timedelta(minutes=5), ist_now)
                    sub_o = df_o[df_o.index >= candle_ts] if not df_o.empty else df_o
                    if not sub_o.empty:
                        cand_p = round(float(sub_o.iloc[-1]["close"]) * (1.0 + config.SLIPPAGE_PCT), 2)
                        cand_feed = f"Angel One Real Traded ({cand_opt['symbol']})"

                if cand_p is None:
                    from src.banknifty.banknifty_das import bs_price
                    cand_p = round(bs_price(c, cand_k, dte_y, opt_type, sigma=0.18), 2)

                cand_cost = round(cand_p * self.bn_lot_size, 2)
                if chosen_strike is None or cand_cost < chosen_cost:
                    chosen_strike = cand_k
                    chosen_c_opt = cand_opt
                    chosen_p = cand_p
                    chosen_cost = cand_cost
                    chosen_feed = cand_feed

                if cand_cost <= config.MAX_CAPITAL_PER_TRADE and cand_p >= config.DYNAMIC_MIN_PREMIUM:
                    chosen_strike = cand_k
                    chosen_c_opt = cand_opt
                    chosen_p = cand_p
                    chosen_cost = cand_cost
                    chosen_feed = cand_feed
                    break

            strike = chosen_strike
            c_opt = chosen_c_opt
            entry_p = chosen_p
            cost = chosen_cost
            feed_label = chosen_feed

            if cost > config.MAX_CAPITAL_PER_TRADE or entry_p < config.DYNAMIC_MIN_PREMIUM:
                return

            total_deployed = self._deployed_option_capital()
            if (total_deployed + cost) > config.INITIAL_CAPITAL:
                return

            target_p = round(entry_p * (1.0 + config.S1_TARGET_PCT), 2)
            sl_p = round(entry_p * (1.0 - config.S1_SL_PCT), 2)
            trig_pct = getattr(config, "S1_TRAIL_TRIGGER_PCT", 0.50)
            floor_pct = getattr(config, "S1_TRAIL_FLOOR_PCT", 0.10)
            trig_p = round(entry_p * (1.0 + trig_pct), 2)
            floor_p = round(entry_p * (1.0 + floor_pct), 2)

            sym_str = c_opt["symbol"] if c_opt else f"BANKNIFTY{strike}{opt_type}"

            decision_time = get_ist_now()
            pos_data = {
                "signal_time": candle_ts.isoformat(),
                "entry_time": decision_time,
                "spot_entry": c,
                "contract": c_opt,
                "opt_type": opt_type,
                "strike": strike,
                "symbol": sym_str,
                "entry_p": entry_p,
                "cost": cost,
                "target_p": target_p,
                "sl_p": sl_p,
                "trailed": False,
                "data_feed": feed_label
            }
            try:
                pos_data["entry_alert_accepted"] = send_trade_entry_alert(
                    strategy="Strategy 1: BankNIFTY 15M Directional Breakout",
                    spot=c,
                    opt_type=opt_type,
                    strike=str(sym_str),
                    entry_p=entry_p,
                    ce_str=sym_str if opt_type == "CE" else "",
                    pe_str=sym_str if opt_type == "PE" else "",
                    ce_p=entry_p if opt_type == "CE" else 0.0,
                    pe_p=entry_p if opt_type == "PE" else 0.0,
                    tot_cost=cost,
                    win_target_pct=config.S1_TARGET_PCT,
                    lose_stop_pct=config.S1_SL_PCT,
                    max_hold_mins=360,
                    time_str=decision_time.strftime("%H:%M:%S"),
                    qty=self.bn_lot_size,
                    date_str=str(today_date)
                )
            except Exception as e:
                print(f"[WARN] Failed to send S1 entry alert: {e}")
            self.on_trade_entry("s1", "Strategy 1: BankNIFTY 15M Directional Breakout", pos_data)

    def process_live_futures_f1(self, df_fut_1m: pd.DataFrame, today_date, ist_now, contract: dict = None):
        """
        Real-time & overnight execution engine for Futures F1: Nifty 15M SMA 10/30 Trend.
        - Dedicated INR 3,50,000 capital pool (never blocks Options S1-S2).
        - Persists multi-day overnight positions cleanly via active_positions['f1'] + data/futures_state.json.
        - Automatically rolls over on monthly expiry day after F1_ROLLOVER_TIME.
        """
        if not config.F1_ENABLED:
            return
        if df_fut_1m is None or df_fut_1m.empty:
            return

        f_state = load_futures_state()
        cur_pos = self.active_positions.get("f1")

        # 1. Monthly Expiry Day Rollover Guard
        if cur_pos is not None and contract is not None:
            pos_contract = cur_pos.get("contract") or {}
            pos_exp_raw = pos_contract.get("expiry_date") or pos_contract.get("expiry")
            exp_dt = None
            if isinstance(pos_exp_raw, datetime):
                exp_dt = pos_exp_raw.date()
            elif isinstance(pos_exp_raw, date):
                exp_dt = pos_exp_raw
            elif pos_exp_raw:
                try:
                    exp_dt = date.fromisoformat(str(pos_exp_raw)[:10])
                except Exception:
                    try:
                        exp_dt = datetime.strptime(str(pos_exp_raw), "%d%b%Y").date()
                    except Exception:
                        exp_dt = None

            roll_h, roll_m = map(int, config.F1_ROLLOVER_TIME.split(":"))
            if exp_dt is not None and (today_date > exp_dt or (today_date == exp_dt and ist_now.time() >= dtime(roll_h, roll_m))):
                next_c = get_active_futures_contract(today_date, "NIFTY", exclude_expiry_today=True)
                if next_c and next_c["symbol"] != pos_contract.get("symbol"):
                    old_raw = None
                    if self.smart_api and pos_contract.get("token"):
                        try:
                            ltp_o = self.smart_api.ltpData(pos_contract.get("exch_seg", "NFO"), pos_contract["symbol"], str(pos_contract["token"]))
                            if ltp_o and ltp_o.get("status") and ltp_o.get("data") and float(ltp_o["data"].get("ltp", 0)) > 0:
                                old_raw = float(ltp_o["data"]["ltp"])
                        except Exception:
                            pass
                    new_raw = None
                    if self.smart_api and next_c.get("token"):
                        try:
                            ltp_n = self.smart_api.ltpData(next_c.get("exch_seg", "NFO"), next_c["symbol"], str(next_c["token"]))
                            if ltp_n and ltp_n.get("status") and ltp_n.get("data") and float(ltp_n["data"].get("ltp", 0)) > 0:
                                new_raw = float(ltp_n["data"]["ltp"])
                        except Exception:
                            pass

                    if old_raw is None or new_raw is None:
                        print("[WARN] F1 rollover pending quotes for both contracts")
                        return

                    lot_sz = int(cur_pos.get("lot_size", config.LOT_SIZE))
                    n_lots = int(cur_pos.get("lots", config.FUTURES_LOTS))
                    slip = config.FUTURES_SLIPPAGE_PTS
                    closed = _build_closed_trade_record(
                        cur_pos, old_raw, ist_now, "Monthly Expiry Rollover (Exit)", lot_sz, n_lots, slip
                    )
                    try:
                        closed["exit_alert_accepted"] = send_futures_exit_alert(
                            strategy=config.F1_STRATEGY_NAME,
                            symbol=str(cur_pos.get("symbol", "")),
                            direction=str(closed["direction"]),
                            entry_p=float(closed["entry_p"]),
                            exit_p=float(closed["exit_p"]),
                            exit_reason=closed["exit_reason"],
                            gross_pnl=float(closed["gross_pnl"]),
                            charges=float(closed["charges"]),
                            net_pnl=float(closed["net_pnl"]),
                            entry_date=str(closed["entry_date"]),
                            entry_time=str(closed["entry_time"]),
                            exit_date=str(closed["exit_date"]),
                            time_str=str(closed["exit_time"]),
                        )
                    except Exception as e:
                        print(f"[WARN] Failed to send F1 rollover exit alert: {e}")
                    self.on_futures_exit(closed)

                    basis_diff = new_raw - old_raw
                    direction = str(closed["direction"]).upper()
                    new_entry = round((new_raw + slip) if direction == "LONG" else (new_raw - slip), 2)
                    new_sl = round(float(cur_pos.get("sl_p", 0.0)) + basis_diff, 2)
                    new_lot_size = int(next_c.get("lotsize") or lot_sz)
                    new_pos = {
                        "signal_time": ist_now.isoformat(),
                        "entry_time": ist_now,
                        "entry_date": str(today_date),
                        "spot_entry": round(new_raw, 2),
                        "contract": next_c,
                        "opt_type": direction,
                        "direction": direction,
                        "instrument_type": "FUTURES",
                        "strike": next_c["symbol"],
                        "symbol": next_c["symbol"],
                        "entry_p": new_entry,
                        "cost": round(config.FUTURES_MARGIN_PER_LOT * n_lots, 2),
                        "target_p": 0.0,
                        "sl_p": new_sl,
                        "atr_entry": cur_pos.get("atr_entry", 0.0),
                        "rsi_entry": cur_pos.get("rsi_entry", 50.0),
                        "high_p": new_entry,
                        "low_p": new_entry,
                        "lots": n_lots,
                        "lot_size": new_lot_size,
                        "overnight": True,
                        "data_feed": f"Angel One Real Futures ({next_c['symbol']} Rollover)",
                    }
                    try:
                        new_pos["entry_alert_accepted"] = send_futures_entry_alert(
                            strategy=config.F1_STRATEGY_NAME,
                            symbol=next_c["symbol"],
                            direction=direction,
                            entry_p=new_entry,
                            sl_p=new_sl,
                            rsi_val=float(new_pos.get("rsi_entry", 50.0)),
                            atr_val=float(new_pos.get("atr_entry", 0.0)),
                            lots=n_lots,
                            qty=new_lot_size * n_lots,
                            margin_cost=new_pos["cost"],
                            pool_capital=config.FUTURES_INITIAL_CAPITAL,
                            time_str=ist_now.strftime("%H:%M:%S"),
                            date_str=str(today_date),
                        )
                    except Exception as e:
                        print(f"[WARN] Failed to send F1 rollover entry alert: {e}")
                    self.on_futures_entry(new_pos)

                    sync_futures_candles(self.smart_api, today_date, exclude_expiry_today=True)
                    return

        if cur_pos and contract and cur_pos.get("symbol") and contract.get("symbol") != cur_pos["symbol"]:
            print("[WARN] F1 waiting for candles from the held contract")
            return

        # 2. Fetch live LTP for Futures SL & bar-close accuracy
        live_ltp = None
        if self.smart_api and contract and contract.get("token"):
            try:
                ltp_res = self.smart_api.ltpData(contract.get("exch_seg", "NFO"), contract["symbol"], str(contract["token"]))
                if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                    live_ltp = round(float(ltp_res["data"]["ltp"]), 2)
            except Exception:
                pass

        last_1m_ts = datetime.fromisoformat(f_state["last_1m_bar"]) if f_state.get("last_1m_bar") else None
        last_15m_ts = datetime.fromisoformat(f_state["last_15m_bar"]) if f_state.get("last_15m_bar") else None

        new_pos, opened_events, closed_events, new_1m_ts, new_15m_ts = step_futures_bars(
            df_fut_1m=df_fut_1m,
            active_pos=cur_pos,
            last_1m_ts=last_1m_ts,
            last_15m_ts=last_15m_ts,
            now_dt=ist_now,
            contract=contract,
            live_ltp=live_ltp,
        )

        def record_entry(entry):
            e_dt = entry["entry_time"]
            try:
                entry["entry_alert_accepted"] = send_futures_entry_alert(
                    strategy=config.F1_STRATEGY_NAME,
                    symbol=str(entry.get("symbol", "NIFTYFUT")),
                    direction=str(entry.get("direction", "LONG")),
                    entry_p=float(entry.get("entry_p", 0.0)),
                    sl_p=float(entry.get("sl_p", 0.0)),
                    rsi_val=float(entry.get("rsi_entry", 50.0)),
                    atr_val=float(entry.get("atr_entry", 0.0)),
                    lots=int(entry.get("lots", config.FUTURES_LOTS)),
                    qty=int(entry.get("lot_size", config.LOT_SIZE)),
                    margin_cost=float(entry.get("cost", config.FUTURES_MARGIN_PER_LOT)),
                    pool_capital=config.FUTURES_INITIAL_CAPITAL,
                    time_str=e_dt.strftime("%H:%M:%S") if hasattr(e_dt, "strftime") else str(e_dt),
                    date_str=e_dt.strftime("%Y-%m-%d") if hasattr(e_dt, "strftime") else str(today_date),
                )
            except Exception as e:
                print(f"[WARN] Failed to send F1 entry alert: {e}")
            self.on_futures_entry(entry)
        pending_entries = iter(opened_events)
        entry = next(pending_entries, None)
        for tr_close in closed_events:
            if entry and entry["signal_time"] == tr_close.get("signal_time"):
                record_entry(entry)
                entry = next(pending_entries, None)
            try:
                tr_close["exit_alert_accepted"] = send_futures_exit_alert(
                    strategy=config.F1_STRATEGY_NAME,
                    symbol=str(tr_close.get("symbol", "")),
                    direction=str(tr_close.get("direction", "LONG")),
                    entry_p=float(tr_close.get("entry_p", 0.0)),
                    exit_p=float(tr_close.get("exit_p", 0.0)),
                    exit_reason=str(tr_close.get("exit_reason", "")),
                    gross_pnl=float(tr_close.get("gross_pnl", 0.0)),
                    charges=float(tr_close.get("charges", 0.0)),
                    net_pnl=float(tr_close.get("net_pnl", 0.0)),
                    entry_date=str(tr_close.get("entry_date", "")),
                    entry_time=str(tr_close.get("entry_time", "")),
                    exit_date=str(tr_close.get("exit_date", "")),
                    time_str=str(tr_close.get("exit_time", "")),
                )
            except Exception as e:
                print(f"[WARN] Failed to send F1 exit alert: {e}")
            self.on_futures_exit(tr_close)

        if entry is not None and new_pos is not None:
            record_entry(new_pos)
        elif new_pos is not None and not opened_events:
            self.active_positions["f1"] = new_pos
            if cur_pos is None or (cur_pos.get("high_p") != new_pos.get("high_p") or cur_pos.get("low_p") != new_pos.get("low_p")):
                self.save_active_positions()

        state_changed = False
        if new_1m_ts is not None and new_1m_ts.isoformat() != f_state.get("last_1m_bar"):
            f_state["last_1m_bar"] = new_1m_ts.isoformat()
            state_changed = True
        if new_15m_ts is not None and new_15m_ts.isoformat() != f_state.get("last_15m_bar"):
            f_state["last_15m_bar"] = new_15m_ts.isoformat()
            state_changed = True
        if contract and contract.get("symbol") != f_state.get("active_symbol"):
            f_state["active_symbol"] = contract["symbol"]
            f_state["active_token"] = str(contract["token"])
            f_state["expiry_date"] = str(contract["expiry_date"])
            state_changed = True
        if state_changed:
            save_futures_state(f_state)

    def run_live_loop(self):
        """Continuously monitors Validated Options Portfolio (P1-P4) + Futures (F1) during market hours."""
        print("\n" + "=" * 85)
        print("   NIFTY OPTIONS PORTFOLIO (P1-P4) + FUTURES (F1) LIVE TRADING ENGINE ACTIVE")
        print("   Portfolio P1-P4: P1(15m PM ST), P2(EMA20 ON), P3(3D IBS ON), P4(10m AM Pullback)")
        print("   Futures: F1 (Nifty 15M SMA 10/30 Trend · Overnight ON · ₹3,50,000 Pool)")
        print("=" * 85)

        ist_now = get_ist_now()
        today_date = ist_now.date()
        if not self.shift:
            try:
                from src.utils.git_sync import git_sync_pull
                git_sync_pull()
            except Exception:
                pass
        self.init_today_state(today_date)
        if self.broker:
            if self.book == "E":
                self.feed.parallel_books = True
                self.feed.book = "E"
                for key, pos in self.active_positions.items():
                    self._track_open(key, pos)
            if self.shadow:
                self.shadow.smart_api = self.smart_api
                self.feed.parallel_books = True
                self.shadow.feed = self.feed
                self.shadow.broker = PaperBroker(self.broker.depth,now=get_ist_now)
                self.shadow.init_today_state(today_date)
                for engine in self.books():
                    for key,pos in engine.active_positions.items():
                        engine._track_open(key,pos)
            from src.paper_handoff import resume
            from src.cloud_health import start_monitor
            message = resume(self,self.receipt) if self.receipt else None
            if not self.receipt.get("previous"):
                if self.book == "E":
                    # Persist simultaneous opening crossings before a timed
                    # P2 sell can wait for depth or journal delivery.
                    if self.latch_transfer_exits():
                        self.save_active_positions()
                    self._paper_wait(.01)
                self._warm_depth(today_date)
            if os.getenv("NFOP_NINE")=="1":
                from src.nine import Nine
                self.nine=Nine(self)
                self.nine.start()
            self.health_monitor = start_monitor(self.broker.depth,self)
            if self.health_monitor and isinstance(self.feed,LiveFeed):
                if getattr(self.feed,"history_error",None) and not message:
                    self.health_monitor.warn("P1–P4 history unverified · entries blocked · exits monitored")
                if not self.broker.depth.tokens:
                    self.health_monitor.warn("WS options subscription list empty. Verify NFO master.")
            if self.risk:
                self._paper_wait(.01)
            if self.shadow:
                self.shadow.health_monitor = self.health_monitor
                self._paper_wait(.01)
            if message:
                print("[HANDOFF]",message)
                if self.health_monitor:
                    self.health_monitor.stats["handoff"] = message
                    self.health_monitor.stats["handoff_verified"] = getattr(self, "handoff_verified", False)
                    self.health_monitor.warn(("🔄 " if getattr(self,"handoff_verified",False) else "⚠️ ")+message)
                retry_pending_alerts()

        f1_open = self.active_positions.get("f1")
        f1_wake_line = (
            f"   🌙 *Recovered Overnight Position:* `{f1_open.get('direction')} {f1_open.get('symbol')}` "
            f"@ ₹{float(f1_open.get('entry_p', 0)):,.2f} (SL ₹{float(f1_open.get('sl_p', 0)):,.2f})\n"
            if f1_open else "   ⚪ *Overnight Position:* Flat (Watching next 15m cross)\n"
        )

        if self.target_strategy == "portfolio":
            # The transfer notification already confirms the afternoon session.
            if not (self.nine and os.getenv("NFOP_SESSION")=="afternoon"):
                send_telegram_alert(
                    (f"🚀 Nine strategies · PAPER · {ist_now:%H:%M} IST\n"
                     "🔒 Real orders disabled · /status" if self.nine else
                    f"🚀 Final E · PAPER · {ist_now:%H:%M:%S} IST\n"
                    f"🔎 {os.getenv('NFOP_SESSION','local').title()} · P1–P4 · 1 lot\n"
                    "🔒 Real orders disabled · /e · /journal"),
                    alert_key=f"PORTFOLIO:{today_date}:{os.getenv('NFOP_SESSION','local')}")
        else:
            send_telegram_alert(
            f"🚀 *Trading Bot Woke Up (NIFTY Portfolio P1-P4 + Futures F1 Active)*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⏰ *Session Time:* {ist_now.strftime('%I:%M:%S %p')} IST\n"
            f"📅 *Date:* {ist_now.strftime('%A, %d-%b-%Y')}\n\n"
            f"📊 *Portfolio P1-P4 (₹{config.INITIAL_CAPITAL:,.0f} Shared Pool · 0% BSM · Real Options Only):*\n"
            f"• P1: 15m PM SuperTrend+VWAP (`<=₹9,500`, SL -24%, TP +65%)\n"
            f"• P2: 14:59 EMA20 1D Next-Wk Swing (`<=₹6,000`, SL -24%, TP +60%)\n"
            f"• P3: 14:59 Daily IBS 3D Next-Wk Swing (`<=₹6,000`, SL -24%, TP +75%)\n"
            f"• P4: 10m AM Trend Pullback-Reclaim Next-Wk (`<=₹6,000`, SL -22%, TP +65%)\n\n"
            f"⚡ *Futures Trend F1 (Dedicated ₹{config.FUTURES_INITIAL_CAPITAL:,.0f} Pool · Overnight ON):*\n"
            f"• 15m NIFTY FUT `SMA 10/30` | `2.0x ATR SL` | `RSI 50/50` | Opposite-Cross Reversal\n"
            f"{f1_wake_line}\n"
            f"🔔 Instant alerts fire on every entry & exit!\n"
            f"💡 Commands: /status, /today, /pnl, /summary, /journal",
            alert_key=f"WAKEUP:{today_date}",
            force=False
        )

        df_all = pd.DataFrame()
        next_retry = time.monotonic() + 300
        eod_cutoff = self._session_cutoff()
        self.loop_start_mono = time.monotonic()
        while get_ist_now().time() < eod_cutoff:
            if self.shift and self.shift.slot == "morning" and self.shift.release(self,get_ist_now()):
                return
            if self.nine:
                self.nine.publish()
            if self.handoff_time is not None and get_ist_now().time() >= self.handoff_time:
                print(f"[CI HANDOFF] Reached {self.handoff_time.strftime('%H:%M')} IST; saving state before runner timeout.")
                self.save_active_positions()
                return
            if self.max_runtime_mins is not None and (time.monotonic() - self.loop_start_mono) >= (self.max_runtime_mins * 60.0):
                print(f"[CI HANDOFF] Reached {self.max_runtime_mins}m runtime cap; saving state before runner timeout.")
                self.save_active_positions()
                return
            ist_now = get_ist_now()
            today_date = ist_now.date()

            # Never spend the entry window retrying old Telegram messages.
            if (time.monotonic() >= next_retry and
                    not any(entry_due(k,ist_now) for k in ("p1","p2","p3","p4"))):
                retry_pending_alerts()
                next_retry = time.monotonic() + 300

            # 1. Sync live candles from Angel One SmartAPI
            try:
                # Startup, five-minute checkpoints and every entry boundary. Exit monitoring
                # uses the independent option feed between spot reads.
                decision = any(entry_due(k,ist_now) for k in ("p1","p2","p3","p4"))
                if isinstance(self.feed,LiveFeed):
                    if decision:
                        self.feed.await_boundary(ist_now.replace(second=0,microsecond=0), self._paper_wait)
                    df_all = self.feed.frame(ist_now)
                    issue = self.feed.coverage_issue
                    if self.health_monitor and issue != getattr(self,"_coverage_issue",""):
                        self.health_monitor.warn((issue+" · P1–P4 paused, exits monitored.")
                                                 if issue else "✅ Spot history restored.")
                    self._coverage_issue = issue
                elif (self.target_strategy == "portfolio" and self.feed and not df_all.empty
                        and not decision and ist_now.minute % 5):
                    pass
                elif self.smart_api:
                    df_all = sync_and_update_candles(self.feed or self.smart_api, CANDLE_FILE, "99926000",
                                                     refresh_overlap=True)
                else:
                    df_all = pd.read_csv(CANDLE_FILE) if os.path.exists(CANDLE_FILE) else pd.DataFrame()
            except Exception as e:
                print(f"[WARN] Nifty candle sync error: {e}")
                if isinstance(self.feed, LiveFeed):
                    self.feed.spot_status = "WS history unavailable · "+type(e).__name__
                    df_all = pd.DataFrame()  # keep supervising exits without unverified signals
                else:
                    df_all = pd.read_csv(CANDLE_FILE) if os.path.exists(CANDLE_FILE) else pd.DataFrame()

            need_bn = (self.target_strategy in ["s1", "directional"]) or (config.LEGACY_OPTIONS_ENABLED_IN_ALL and self.target_strategy in ["all", "options"])
            if need_bn:
                time.sleep(2.0)  # Enforce SmartAPI rate limit pause between instruments
                try:
                    if self.smart_api:
                        df_bn = sync_and_update_candles(self.smart_api, BANKNIFTY_CANDLE_FILE, "99926009")
                    else:
                        df_bn = pd.read_csv(BANKNIFTY_CANDLE_FILE) if os.path.exists(BANKNIFTY_CANDLE_FILE) else pd.DataFrame()
                except Exception as e:
                    print(f"[WARN] BankNifty candle sync error: {e}")
                    df_bn = pd.read_csv(BANKNIFTY_CANDLE_FILE) if os.path.exists(BANKNIFTY_CANDLE_FILE) else pd.DataFrame()
            else:
                df_bn = pd.DataFrame()

            df_fut = pd.DataFrame()
            fut_contract = None
            if config.F1_ENABLED and self.target_strategy in ["all", "futures", "f1"]:
                time.sleep(1.5)
                try:
                    df_fut, fut_contract = sync_futures_candles(self.smart_api, today_date)
                except Exception as e:
                    print(f"[WARN] Nifty Futures candle sync error: {e}")
                    df_fut = pd.DataFrame()

            if df_all.empty and df_bn.empty and df_fut.empty and not self.feed:
                self._paper_wait(30)
                continue

            eval_now = get_ist_now()
            if not df_all.empty:
                df_all["timestamp"] = pd.to_datetime(df_all["timestamp"]).dt.tz_localize(None)
                df_all = df_all[df_all["timestamp"] < pd.Timestamp(eval_now).floor("min")]
                day_candles = df_all[df_all["timestamp"].dt.date == today_date]
                spot = float(day_candles["close"].iloc[-1]) if not day_candles.empty else self.get_nifty_spot_price()
            else:
                spot = self.get_nifty_spot_price()

            if not df_bn.empty:
                df_bn["timestamp"] = pd.to_datetime(df_bn["timestamp"]).dt.tz_localize(None)
                df_bn = df_bn[df_bn["timestamp"] < pd.Timestamp(eval_now).floor("min")]
                day_bn_candles = df_bn[df_bn["timestamp"].dt.date == today_date]
                bn_spot = float(day_bn_candles["close"].iloc[-1]) if not day_bn_candles.empty else self.get_banknifty_spot_price()
            else:
                bn_spot = self.get_banknifty_spot_price() if need_bn else 0.0

            # Execute real-time tracking across Portfolio P1-P4 + Futures F1 (+ legacy S1-S2 only when requested)
            if config.PORTFOLIO_ENABLED and self.target_strategy in ["all", "options", "portfolio", "p1", "p2", "p3", "p4"]:
                run_keys = ["p4", "p1", "p3", "p2"] if self.target_strategy in ["all", "options", "portfolio"] else [self.target_strategy]
                minute = eval_now.replace(second=0,microsecond=0)
                if self.last_poll is not None:
                    missed = self.last_poll + timedelta(minutes=1)
                    while missed < minute:
                        for slot in run_keys:
                            if entry_due(slot,missed):
                                for engine in self.books():
                                    audit_scan(dict(book=engine.book,slot=slot,time=missed.isoformat(),reason="Missed poll",warning=True))
                                if self.health_monitor:
                                    self.health_monitor.warn(f"⏰ {slot.upper()} {missed:%H:%M} IST missed poll. No backfill.")
                        missed += timedelta(minutes=1)
                self.last_poll = minute
                complete = True
                pending = [] if self.parallel else None
                if self.risk:
                    self.risk.refresh(self, get_ist_now())
                    if decision and isinstance(self.feed,LiveFeed):
                        self._retry_mark(minute)
                    if self.health_monitor:
                        self._notify_risk_mark(minute, decision)
                for engine in self.books():
                    engine.notifications = pending
                    try:
                        for p_key in run_keys:
                            try:
                                engine._scan_pillar(p_key, df_all, today_date, eval_now, spot)
                            except Exception as e:
                                complete = False
                                print(f"[WARN] Portfolio {p_key.upper()} live error: {type(e).__name__}")
                                if self.health_monitor:
                                    self.health_monitor.warn(f"⚠️ {LABEL[engine.book]} {p_key.upper()} scan exception at {minute:%H:%M} IST")
                    finally:
                        engine.notifications = None
                for engine, args in pending or ():
                    engine._notify_entry(*args)
                if complete:
                    self.completed_poll = minute
                if self.risk:
                    self._checkpoint_protection()

            run_legacy_s1 = (self.target_strategy in ["s1", "directional"]) or (config.LEGACY_OPTIONS_ENABLED_IN_ALL and self.target_strategy in ["all", "options"])
            if config.S1_ENABLED and run_legacy_s1 and not df_bn.empty:
                try:
                    self.process_live_strategy_1(df_bn, today_date, eval_now, bn_spot)
                except Exception as e:
                    print(f"[WARN] Strategy 1 live error: {e}")

            run_legacy_s2 = (self.target_strategy in ["s2", "scalper"]) or (config.LEGACY_OPTIONS_ENABLED_IN_ALL and self.target_strategy in ["all", "options"])
            if config.S2_ENABLED and run_legacy_s2 and not df_all.empty:
                try:
                    self.process_live_strategy_2(df_all, today_date, eval_now, spot)
                except Exception as e:
                    print(f"[WARN] Strategy 2 (Paper Only) live error: {e}")

            if config.F1_ENABLED and self.target_strategy in ["all", "futures", "f1"] and not df_fut.empty:
                try:
                    self.process_live_futures_f1(df_fut, today_date, eval_now, contract=fut_contract)
                except Exception as e:
                    print(f"[WARN] Futures F1 live error: {e}")

            if (self.feed and self.broker and not df_all.empty and spot > 0
                    and self.target_strategy == "portfolio"):
                try:
                    self.feed.warm(today_date,spot,get_ist_now(),self.broker.depth)
                except Exception as exc:
                    print("[WARM] On-demand scan required",type(exc).__name__)

            # LiveFeed.await_boundary services exits until the actual WS seal.
            wake_now = get_ist_now()
            next_poll = eval_now.replace(second=0,microsecond=0)+timedelta(minutes=1)
            if not isinstance(self.feed,LiveFeed) or not any(
                    entry_due(k,next_poll) for k in ("p1","p2","p3","p4")):
                next_poll += timedelta(seconds=5)
            # A slow scan or checkpoint can cross into a new decision minute.
            # Poll immediately if already late. Never backfill an expired entry.
            sleep_secs = (next_poll-wake_now).total_seconds()
            # Readiness is intentionally minted after the last minute seals.
            # A poll at :05 alone races every :06+ validation and can miss
            # every handover window. Service exits during the second check.
            if self.nine and self.shift and self.shift.slot=="morning":
                from src.standby import window
                check_at=wake_now.replace(second=24,microsecond=0)
                if (wake_now.hour>=13 and window(check_at) and wake_now<check_at<next_poll):
                    self._paper_wait((check_at-wake_now).total_seconds())
                    if self.shift.release(self,get_ist_now()):
                        return
                    sleep_secs=(next_poll-get_ist_now()).total_seconds()
            self._paper_wait(max(.1,min(65.,sleep_secs)))

        # Keep trying overdue exits if the depth feed was down at square-off.
        while self.broker and get_ist_now().time() < dtime(15, 30):
            now = get_ist_now()
            if not any(p and p.get("entry_order") and
                       (p.get("pending_exit") or now >= datetime.fromisoformat(p["deadline"]))
                       for engine in self.books() for p in engine.active_positions.values()):
                break
            self._paper_wait(5)
        print("[MARKET CLOSE] Auditing EOD...")
        self.run_eod_accounting()

    def run_eod_accounting(self):
        """Runs end-of-day audit: closes intraday Options (S1-S2), updates Futures (without EOD force-close), and notifies Telegram."""
        df_fut = pd.DataFrame()
        fut_contract = None
        run_f1 = config.F1_ENABLED and self.target_strategy in ["all", "futures", "f1"]
        if isinstance(self.feed,LiveFeed):
            if get_ist_now().time() >= dtime(15,30):
                for wait in (0,3,7,12,20,30):
                    time.sleep(wait)
                    try:
                        report = self.feed.audit(self.smart_api,get_ist_now())
                        report["options"] = self.feed.option_audit(self.smart_api,get_ist_now())
                        print("[WS AUDIT]",report)
                        if self.health_monitor:
                            self.health_monitor.stats["ws_audit"] = report
                        break
                    except Exception as exc:
                        print("[WS AUDIT]", type(exc).__name__)
                        if wait == 30 and self.health_monitor:
                            self.health_monitor.warn("Spot history audit incomplete. Check next-session readiness.")
        elif self.smart_api:
            try:
                print("[EOD] Syncing final candles from Angel One before audit...")
                sync_and_update_candles(self.feed or self.smart_api, CANDLE_FILE, "99926000", refresh_overlap=True)
                time.sleep(1.5)
                sync_and_update_candles(self.smart_api, BANKNIFTY_CANDLE_FILE, "99926009")
                if run_f1:
                    time.sleep(1.5)
                    df_fut, fut_contract = sync_futures_candles(self.smart_api)
            except Exception as e:
                print(f"[WARN] EOD candle sync error: {e}")
        elif run_f1:
            df_fut, fut_contract = sync_futures_candles(None)

        df_all = pd.read_csv(CANDLE_FILE) if os.path.exists(CANDLE_FILE) else pd.DataFrame()
        df_bn = pd.read_csv(BANKNIFTY_CANDLE_FILE) if os.path.exists(BANKNIFTY_CANDLE_FILE) else pd.DataFrame()
        today = get_ist_now().date()
        spot = self.get_nifty_spot_price()
        bn_spot = 0. if isinstance(self.feed,LiveFeed) else self.get_banknifty_spot_price()

        # Close ONLY intraday Options positions (S1, S2, P1, P4); P2/P3 hold overnight unless expiry or max_hold_days reached
        close_time = get_ist_now()
        for key, process, candles, underlying in (
            ("s1", self.process_live_strategy_1, df_bn, bn_spot),
            ("s2", self.process_live_strategy_2, df_all, spot),
        ):
            if self.active_positions.get(key):
                process(candles, today, close_time, underlying)

        for p_key in ("p1", "p4", "p3", "p2"):
            if self.parallel:
                # Never submit simulated exits after the book has closed.
                for engine in self.books():
                    held = engine.active_positions.get(p_key)
                    if held and held.get("pending_exit") and self.health_monitor:
                        self.health_monitor.warn(f"{LABEL[engine.book]} {p_key.upper()} exit unfilled at close, retained for next session.")
                continue
            if self.active_positions.get(p_key) and not df_all.empty:
                try:
                    self.process_live_portfolio_pillar(p_key, df_all, today, close_time, spot, force_eod=True)
                except Exception as e:
                    print(f"[WARN] EOD Portfolio {p_key.upper()} check error: {e}")

        if run_f1 and not df_fut.empty:
            try:
                self.process_live_futures_f1(df_fut, today, close_time, contract=fut_contract)
            except Exception as e:
                print(f"[WARN] EOD Futures reconciliation error: {e}")

        # Sync latest remote journal if running in duplicate or split runner setup
        try:
            from src.utils.git_sync import git_sync_pull
            git_sync_pull()
        except Exception:
            pass

        if self.parallel:
            if self.nine:
                return  # Unified closing dashboard includes all three accounts.
            for engine in self.books():
                try:
                    send_telegram_alert(card(engine.book,today),alert_key=f"{engine.book}:SUMMARY:{today}")
                except Exception as exc:
                    if self.health_monitor:
                        self.health_monitor.warn(f"{LABEL[engine.book]} closing summary failed · {type(exc).__name__}")
            return

        # If summary alert was already sent for today, avoid duplicate post-market simulation/alerts
        summary_key = f"SUMMARY:{today}"
        if is_alert_already_sent(summary_key):
            print(f"[EOD] Session audit and summary for {today} was already delivered. Skipping duplicate audit.")
            return

        daily_net = 0.0
        trades_today = 0
        today_j = pd.DataFrame()
        if os.path.exists("data/trade_journal.csv"):
            try:
                df_j = pd.read_csv("data/trade_journal.csv")
                if not df_j.empty and "date" in df_j.columns and "net_pnl" in df_j.columns:
                    today_j = df_j[df_j["date"].astype(str).str[:10] == str(today)[:10]]
                    if not today_j.empty:
                        trades_today = len(today_j)
                        daily_net = round(float(today_j["net_pnl"].sum()), 2)
            except Exception:
                today_j = pd.DataFrame()

        today_strat_text = today_j["strategy"].astype(str).str.lower() if not today_j.empty and "strategy" in today_j.columns else pd.Series(dtype=str)
        has_s1_today = bool(today_strat_text.str.contains("banknifty 15m", na=False).any()) if not today_strat_text.empty else False
        has_s2_today = bool(today_strat_text.str.contains("pullback scalper", na=False).any()) if not today_strat_text.empty else False

        # Per-strategy EOD reconciliation: catch any active legacy strategy missed live even if sibling strategies traded
        missing_evals = []
        run_legacy_eod = config.LEGACY_OPTIONS_ENABLED_IN_ALL or (self.target_strategy in ["s1", "s2"]) or has_s1_today or has_s2_today
        if run_legacy_eod and not df_bn.empty:
            df_bn["timestamp"] = pd.to_datetime(df_bn["timestamp"]).dt.tz_localize(None)
            if config.S1_ENABLED and self.target_strategy in ["all", "options", "s1", "directional"] and not has_s1_today:
                s1_res = evaluate_strategy_1(df_bn, today, api=self.smart_api)
                missing_evals.append(("Strategy 1: BankNIFTY 15M Directional Breakout", s1_res))

        if run_legacy_eod and not df_all.empty:
            df_all["timestamp"] = pd.to_datetime(df_all["timestamp"]).dt.tz_localize(None)
            if config.S2_ENABLED and self.target_strategy in ["all", "options", "s2", "scalper"] and not has_s2_today:
                s2_res = evaluate_strategy_2(df_all, today, api=self.smart_api)
                missing_evals.append(("Strategy 2: Nifty 1M Pullback Scalper", s2_res))

        reconciled_any = False
        for s_name, s_res in missing_evals:
            if s_res.get("trade_occurred", False) and not s_res.get("is_open"):
                trades_to_notify = s_res["all_trades"] if ("all_trades" in s_res and len(s_res["all_trades"]) > 1) else [s_res]
                for sub_tr in trades_to_notify:
                    sub_tr = dict(sub_tr)
                    sub_tr.setdefault("record_type", "reconstruction")
                    sym_lbl = str(sub_tr.get("symbol") or sub_tr.get("strike") or "")
                    try:
                        sub_tr["exit_alert_accepted"] = send_trade_exit_alert(
                            strategy=s_name,
                            exit_reason=f"EOD Reconciliation - {sub_tr.get('exit_reason', 'audit')}",
                            gross_pnl=float(sub_tr.get("gross_pnl", 0.0)),
                            charges=float(sub_tr.get("charges", 0.0)),
                            net_pnl=float(sub_tr.get("net_pnl", 0.0)),
                            details=(
                                f"{sym_lbl} | Entry: ₹{float(sub_tr.get('entry_p', 0)):.2f} ({sub_tr.get('entry_time', '')})"
                                f" -> Exit: ₹{float(sub_tr.get('exit_p', 0)):.2f} ({sub_tr.get('exit_time', '')})"
                            ),
                            time_str=str(sub_tr.get("exit_time", "")),
                            date_str=str(today),
                            entry_time=str(sub_tr.get("entry_time", "")),
                            strike=sym_lbl,
                        )
                    except Exception as e:
                        print(f"[WARN] Failed to send EOD reconciliation alert for {s_name}: {e}")
                    log_trade_to_journal(today, s_name, sub_tr)
                    trades_today += 1
                    daily_net = round(daily_net + float(sub_tr.get("net_pnl", 0.0)), 2)
                    reconciled_any = True

        if reconciled_any and os.path.exists("data/trade_journal.csv"):
            try:
                df_j = pd.read_csv("data/trade_journal.csv")
                if not df_j.empty and "date" in df_j.columns and "net_pnl" in df_j.columns:
                    today_j = df_j[df_j["date"].astype(str).str[:10] == str(today)[:10]]
                    trades_today = len(today_j)
                    daily_net = round(float(today_j["net_pnl"].sum()), 2)
            except Exception:
                pass
            try:
                refresh_markdown_journal()
            except Exception as e:
                print(f"[WARN] Failed to refresh markdown after EOD reconciliation: {e}")

        # Read cumulative Options PnL
        total_pnl = 0.0
        if os.path.exists("data/trade_journal.csv"):
            try:
                df_j = pd.read_csv("data/trade_journal.csv")
                if not df_j.empty and "net_pnl" in df_j.columns:
                    total_pnl = round(float(df_j["net_pnl"].sum()), 2)
            except Exception:
                total_pnl = daily_net
        else:
            total_pnl = daily_net

        current_balance = round(config.INITIAL_CAPITAL + total_pnl, 2)

        # Read dedicated Futures F1 metrics & open overnight position status
        f_trades_today = 0
        f_daily_net = 0.0
        f_total_pnl = 0.0
        fut_csv = get_futures_journal_path()
        if os.path.exists(fut_csv):
            try:
                df_f = pd.read_csv(fut_csv)
                if not df_f.empty and "net_pnl" in df_f.columns:
                    f_total_pnl = round(float(df_f["net_pnl"].sum()), 2)
                    t_f = df_f[df_f["date"].astype(str).str[:10] == str(today)[:10]]
                    f_trades_today = len(t_f)
                    f_daily_net = round(float(t_f["net_pnl"].sum()), 2)
            except Exception:
                pass
        f_balance = round(config.FUTURES_INITIAL_CAPITAL + f_total_pnl, 2)
        f_open = self.active_positions.get("f1")
        f_open_note = ""
        if f_open:
            cur_f_px = float(df_fut["close"].iloc[-1]) if not df_fut.empty else float(f_open.get("entry_p", 0.0))
            dir_u = str(f_open.get("direction", f_open.get("opt_type", "LONG"))).upper()
            qty_f = int(f_open.get("lot_size", config.LOT_SIZE)) * int(f_open.get("lots", config.FUTURES_LOTS))
            unr = round(((cur_f_px - float(f_open["entry_p"])) if dir_u == "LONG" else (float(f_open["entry_p"]) - cur_f_px)) * qty_f, 2)
            f_open_note = f"{dir_u} {f_open.get('symbol')} @ ₹{float(f_open['entry_p']):,.2f} (MTM {unr:+,.2f} | SL ₹{float(f_open['sl_p']):,.2f})"

        summary_key = f"SUMMARY:{today}"
        if not is_alert_already_sent(summary_key):
            send_daily_summary_alert(
                date_str=today.strftime("%d-%b-%Y"),
                trades_count=trades_today,
                daily_pnl=daily_net,
                total_pnl=total_pnl,
                current_balance=current_balance,
                futures_trades_count=f_trades_today,
                futures_daily_pnl=f_daily_net,
                futures_total_pnl=f_total_pnl,
                futures_balance=f_balance,
                futures_open_note=f_open_note,
            )
        else:
            print(f"[EOD] Daily summary for {today} was already sent. Skipping duplicate.")
        mark_day_as_audited(str(today))

    def _checkpoint_protection(self):
        # Persist threshold crossings even when no order is submitted.
        current = self.risk.checkpoint()
        if self.risk.error or current == self.risk_checkpoint:
            return
        if self.health_monitor:
            from src.paper_books import risk_card
            self.health_monitor.warn("🔒 Final E protection update · " + risk_card())
        if not self.shift or git_sync_push("Final E risk checkpoint"):
            self.risk_checkpoint = current

    def _scan_pillar(self, slot, frame, today, observed, spot):
        if self.feed:
            self.feed.book = self.book
        try:
            return self._scan_account(slot,frame,today,observed,spot)
        finally:
            if self.feed:
                self.feed.book = "E" if self.risk else "A"

    def _scan_account(self, slot, frame, today, observed, spot):
        # Manage positions every poll. Evaluate entries only at their completed boundary.
        if self.active_positions.get(slot):
            if entry_due(slot,observed):
                audit_scan(dict(book=self.book,slot=slot,time=observed.isoformat(),reason="Managing existing position"))
            return self.process_live_portfolio_pillar(slot,frame,today,observed,spot)
        if not entry_due(slot,observed):
            return
        boundary = observed.replace(second=0,microsecond=0)
        if self.last_scan.get(slot) == boundary:
            return
        self.last_scan[slot] = boundary
        started = time.monotonic()
        event = dict(book=self.book,slot=slot,time=boundary.isoformat(),reason="No spot signal")
        feed = self.feed
        if feed:
            feed.scan = None
            feed.scan_slot = slot
            feed.spot_reason = "UNVERIFIED · missing indicator or completed bar"
            before = feed.requests,feed.hits,feed.throttles
        warn = False
        try:
            last = boundary-timedelta(minutes=1)
            if not self.broker or not feed:
                event["reason"],warn = "Market data unavailable",True
            elif self.risk and (block := self.risk.reason()):
                event["reason"], warn = block, bool(self.risk.error)
            elif paused():
                event["reason"] = "Entries paused"
            elif slot == "p2" and self.book in ("B", "E") and self.swing_exit_day == today:
                event["reason"] = "Pause after P2/P3 exit today"
            elif slot == "p2" and self.book != "E" and self.p3_entered_today_date == today:
                event["reason"] = "P3 already entered"
            elif self.daily_trade_count.get(slot,0) or self._active_option_count() >= config.PORTFOLIO_MAX_SLOTS:
                event["reason"] = ("Daily entry already used" if self.daily_trade_count.get(slot,0)
                                   else "No free portfolio slot")
            elif (get_ist_now()-boundary).total_seconds() >= config.PAPER_MAX_ENTRY_SECONDS:
                event["reason"],warn = "Entry window elapsed",True
            elif frame.empty or last not in frame.attrs.get("confirmed",set()):
                event["reason"],warn = "Signal candle not confirmed · "+feed.spot_status,True
            else:
                required = pd.date_range(boundary.replace(hour=9,minute=15),last,freq="min")
                if not required.isin(frame.timestamp).all():
                    feed.spot_seeded = False
                    missing = required[~required.isin(frame.timestamp)]
                    event["reason"],warn = f"Gap in spot session · {len(missing)} missing, first {missing[0]:%H:%M}",True
                else:
                    result = self.process_live_portfolio_pillar(slot,frame,today,observed,spot)
                    if not feed.scan and not result:
                        event["reason"] = feed.spot_reason
                        warn = feed.spot_reason.startswith("UNVERIFIED")
                    if feed.scan:
                        event.update(feed.scan)
                        warn = bool(feed.scan.get("missing") or not (feed.scan["received"] or feed.scan.get("screened"))
                                    or "deadline" in feed.scan["reason"] or "late" in feed.scan["reason"])
                    if result:
                        event["reason"] = result
                        warn = result != "Filled"
        except Exception as exc:
            event["reason"],warn = "Scan failure " + type(exc).__name__,True
            raise
        finally:
            if event.get("oi_missing"):
                warn = True
                event["reason"] += f" · Missing signal OI on {event['oi_missing']} contracts"
            if event.get("oi_rejected") and not event.get("oi_missing") and event["reason"] != "Filled":
                event["reason"] += f" · OI unavailable or low on {event['oi_rejected']} contracts"
            if feed:
                event["spot_status"] = feed.spot_status
                event.update(requests=feed.requests-before[0],cache_hits=feed.hits-before[1],
                             throttles=feed.throttles-before[2])
            event["elapsed_ms"] = round((time.monotonic()-started)*1000)
            event["warning"] = warn
            audit_scan(event)
            # One alert for a persistent history outage. Keep all decisions
            # in the audit and always notify the once-daily swing windows.
            repeated = (slot in ("p1","p4") and "handover history unverified" in event["reason"]
                        and getattr(self,"_coverage_issue","")=="Handover history unavailable")
            if warn and self.health_monitor and not repeated:
                self.health_monitor.warn(f"⚠️ {LABEL[self.book]} {slot.upper()} {boundary:%H:%M} IST · {event['reason']} "
                                         f"({event['elapsed_ms']} ms). Check the scan archive.")


    def _buffer_overnight(self):
        """Subscribe before opening, without touching ownership or loading risk early."""
        with open(self.position_path,encoding="utf-8-sig") as file:
            positions = json.load(file)
        for slot in ("p1","p2","p3","p4"):
            pos = positions.get(slot)
            if pos and pos.get("entry_order") and not pos.get("closed_record"):
                token = str(pos["contract"]["token"])
                if not token.isdigit():
                    raise ValueError("Invalid overnight contract token")
                self.broker.depth.track_open(token)

    def _warm_depth(self, today):
        """Subscribe to both active ranks around spot plus exact restored contracts."""
        from src.data.real_option_feed import get_option_contract_by_rank
        tokens = [(p.get("contract") or {}).get("token") for engine in self.books() for p in engine.active_positions.values() if p]
        self.broker.depth.subscribe(tokens)
        try:
            if isinstance(self.feed,LiveFeed):
                self.feed.warm(today,self.feed.index_price(),get_ist_now(),self.broker.depth)
                return
            data = self.smart_api.ltpData("NSE", "Nifty 50", "99926000")
            spot = float(data["data"]["ltp"])
            if not spot or spot <= 0:
                return
            atm = round(spot/config.STRIKE_STEP)*config.STRIKE_STEP
            for rank in (1, 2):
                for offset in range(-16, 17):
                    for side in ("CE", "PE"):
                        contract = get_option_contract_by_rank(today, atm+offset*config.STRIKE_STEP,
                                                               side, expiry_rank=rank)
                        if contract:
                            tokens.append(contract["token"])
            self.broker.depth.subscribe(tokens)
        except Exception as exc:
            print("[PAPER] On-demand subscriptions only:", type(exc).__name__)

    def _notify_risk_mark(self, minute, decision):
        # Suppress one transient stale sample only. Entry gating still uses
        # the original risk error, and failed decision checks alert at once.
        error = self.risk.error
        previous = getattr(self, "_risk_issue", "")
        if not error:
            self._mark_since = None
        elif not getattr(self, "_mark_since", None):
            self._mark_since = minute
        if (error.endswith("stale or future quote") and not decision and not previous
                and minute == self._mark_since):
            print("[risk] Transient mark rejection", minute)
            return
        if error != previous:
            self.health_monitor.warn(error or "✅ Final E risk mark restored")
            self._risk_issue = error

    def _retry_mark(self, minute):
        # Wait for executable depth while still checking exits. Do not extend entry time.
        for _ in range(24):
            if not self.risk.error or not any(self.active_positions.get(k) for k in ("p1","p2","p3","p4")):
                return
            if (get_ist_now()-minute).total_seconds() >= min(22,config.PAPER_MAX_ENTRY_SECONDS):
                return
            self._paper_wait(.25)
            self.risk.refresh(self,get_ist_now())

    def _paper_wait(self, seconds):
        """Keep managing exits between candle polls. Only this loop mutates positions."""
        until = time.monotonic()+seconds
        while time.monotonic()<until:
            watching = False
            for engine in self.books():
                for slot in ("p1", "p2", "p3", "p4"):
                    pos = engine.active_positions.get(slot)
                    if not engine.broker or not pos or not pos.get("entry_order"):
                        continue
                    watching = True
                    try:
                        engine._check_depth_exit(slot, pos, get_ist_now())
                    except Exception as exc:
                        print("[PAPER] Exit monitor:", slot, type(exc).__name__)
            remaining = max(0, until-time.monotonic())
            time.sleep(min(.25, remaining) if watching else remaining)
            if not watching:
                return

    @staticmethod
    def note_bid(pos, now, bid):
        """Record a stop/target crossing. Execution still requires a new book."""
        stop = pos["sl_p"]
        if pos.get("trail_armed"):
            stop = max(stop, round(pos["entry_p"]*(1+pos["trail_floor_pct"]),2),
                       round(pos["peak_p"]*(1-pos["trail_giveback_pct"]),2))
        if bid and bid <= stop:
            reason = "Trail Stop Hit" if pos.get("trail_armed") else "SL Hit"
        elif bid and bid >= pos["tp_p"] and now.replace(second=0,microsecond=0) > pd.Timestamp(pos["entry_time"]).floor("min"):
            reason = "TP Hit"
        elif now >= datetime.fromisoformat(pos["deadline"]):
            reason = "Time/Expiry Exit"
        else:
            return False
        pos["pending_exit"] = {"reason": reason, "reference": bid,
                               "triggered_at": now.isoformat()}
        return True

    def _latch_buffered_exit(self, slot, pos):
        if slot not in self.buffered_from or pos.get("pending_exit") or pos.get("closed_record"):
            return False
        token = str(pos["contract"]["token"])
        entry = pd.Timestamp(pos["entry_time"])
        for stamp,bid in self.broker.depth.since(token,self.buffered_from[slot]):
            self.buffered_from[slot] = stamp
            if stamp > entry and self.note_bid(pos,stamp,bid):
                return True
        return False

    def latch_transfer_exits(self):
        # Capture all buffered crossings before starting any execution.
        changed = False
        for slot,pos in self.active_positions.items():
            if pos and pos.get("entry_order") and self._latch_buffered_exit(slot,pos):
                changed = True
        return changed

    def _check_depth_exit(self, slot, pos, now):
        """Trigger on executable bids and retain unfilled exit intent across restarts."""
        if pos.get("closed_record"):
            self._finish_portfolio_exit(slot, pos, pos["closed_record"])
            return True
        if not pos.get("pending_exit") and pd.Timestamp(pos["entry_time"]).date()<now.date():
            token=str(pos["contract"]["token"])
            first=now.replace(hour=9,minute=15,second=0,microsecond=0)
            held=getattr(self,"held_bars",None)
            bar=getattr(held,"opening",{}).get((token,first))
            reader=getattr(self.broker.depth,"upstox",None)
            candidates=(bar,getattr(reader,"opening_bar",{}).get(token),
                        getattr(reader,"angel_opening",{}).get(token))
            bar=min((b for b in candidates if isinstance(b,tuple) and len(b)==4
                     and b[0]==first and 0<b[2]<=b[1]<=b[3]),key=lambda b:b[2],default=None)
            if (isinstance(bar,tuple) and len(bar)==4 and bar[0]==first
                    and 0<bar[2]<=pos["sl_p"] and self.note_bid(pos,now,bar[2])):
                # Record the low as evidence only. Execution still needs a new full book.
                pos["pending_exit"].update(reference=None,candle=first.isoformat(),opening_low=bar[2])
                self.save_active_positions()
        if pos.get("protect_p3") and not pos.get("pending_exit"):
            minute = now.isoformat(timespec="minutes")
            if minute != pos.get("protect_minute"):
                try:
                    net = bid_value(pos, self.broker.depth, now)
                except (ValueError, KeyError, TypeError):
                    pass  # Ordinary stops and time exits must remain active.
                else:
                    pos["protect_minute"] = minute
                    peak = pos["protect_peak"] = max(net, pos.get("protect_peak", 0))
                    if peak >= 1200 and net <= peak / 2:
                        pos["pending_exit"] = dict(reason="P3 capital protection", reference=None,
                                                   triggered_at=now.isoformat())
                    self.save_active_positions()
        if self._latch_buffered_exit(slot,pos):
            self.save_active_positions()
        if not pos.get("pending_exit"):
            token = str(pos["contract"]["token"])
            quote = self.broker.depth.snapshot(token, now-timedelta(seconds=config.PAPER_QUOTE_MAX_SECONDS),
                                               fallback=False)
            bid = None
            if (quote is not None and quote.token == token
                    and quote.timestamp >= pd.Timestamp(pos["entry_time"])):
                try:
                    quote.validate(now)
                    bid = quote.bids[0][0]
                except ValueError:
                    pass
            if not self.note_bid(pos,now,bid):
                held=getattr(self,"held_bars",None)
                if not held or not held.advance(pos,now):
                    return False
                self.save_active_positions()
                if not pos.get("pending_exit"):
                    return False
            else:
                self.save_active_positions()
        if now < datetime.fromisoformat(pos.get("retry_at", "2000-01-01")):
            return True
        pending = pos["pending_exit"]
        pos["retry_at"] = (now+timedelta(seconds=5)).isoformat()
        from contextlib import nullcontext
        with self.nine.cash if self.nine else nullcontext():
            order = self.broker.execute(pos, "SELL", pending["reference"])
        if order is None:
            if self.broker.last_rejection == "wide scheduled opening spread":
                # Retry on another post-submission book without sleeping under the cash lock.
                pos["retry_at"] = now.isoformat()
                return True
            if self.health_monitor and not pending.get("warned"):
                self.health_monitor.warn(f"⚠️ {LABEL[self.book]} {slot.upper()} exit pending · {self.broker.last_rejection}. Retrying.")
                pending["warned"] = True
            self.save_active_positions()
            return True
        closed = close_record(pos, order)
        pos["closed_record"] = closed
        self.save_active_positions()
        self._finish_portfolio_exit(slot, pos, closed)
        return True


    def _finish_portfolio_exit(self, slot, pos, closed):
        try:
            closed["exit_alert_accepted"] = send_trade_exit_alert(
                portfolio=self.book,
                strategy=pos["strategy_name"],
                exit_reason=closed["exit_reason"],
                gross_pnl=closed["gross_pnl"],
                charges=closed["charges"],
                net_pnl=closed["net_pnl"],
                details=(
                    f"{pos['symbol']} × {pos.get('lots',1)} lot(s) | Entry: ₹{closed['entry_p']:.2f} ({closed['entry_time']})"
                    f" -> Exit: ₹{closed['exit_p']:.2f} ({closed['exit_time']})"
                ),
                time_str=closed["exit_time"],
                date_str=closed["date"],
                entry_time=closed["entry_time"],
                strike=closed["strike"],
                opt_type=closed["leg"],
            )
        except Exception as e:
            print(f"[WARN] Failed to send {slot.upper()} exit alert: {e}")
        self.buffered_from.pop(slot,None)
        self.on_trade_exit(slot, pos["strategy_name"], closed)

    def process_live_portfolio_pillar(
        self,
        slot_key: str,
        df_nifty: pd.DataFrame,
        today_date,
        ist_now,
        spot: float,
        force_eod: bool = False,
        candles_override: dict = None,
        max_entry_lag_mins: int = 10,
    ):
        """
        Real-time & replay-parity lifecycle handler for NIFTY Portfolio Pillars (P1-P4):
        - Enforces zero BSM/synthetic fallback via get_real_only_candle_feed
        - Enforces shared INR 100,000+ equity pool budget & PORTFOLIO_MAX_SLOTS=4
        - Manages intraday exits (P1, P4) and multi-day overnight swings (P2, P3) cleanly.
        """
        pos = self.active_positions.get(slot_key)
        live = candles_override is None and not self.replay_mode
        if live and pos and pos.get("entry_order"):
            if not self.broker:
                return
            if self._check_depth_exit(slot_key, pos, get_ist_now()):
                return
            # Unified positions already process completed candles on the fast
            # exit loop. A second pass would skip gaps or advance stops twice.
            if getattr(self,"held_bars",None) is not None:
                return
        if pos is not None:
            k_str = int(pos["strike"])
            o_type = pos["opt_type"]
            if candles_override is not None:
                df_opt = candles_override.get((k_str, o_type), pd.DataFrame())
            elif pos.get("entry_order") and isinstance(self.feed,CandleFeed):
                # Reuse the normalized, completed-bar cache across both books.
                # Never save an unfinished candle and reuse it as a closed bar.
                end = ist_now.replace(second=0,microsecond=0)-timedelta(minutes=1)
                opening = ist_now.replace(hour=9,minute=15,second=0,microsecond=0)
                if end < opening:
                    return
                df_opt = self.feed.bars(pos["contract"],opening,end,get_ist_now()+timedelta(seconds=5))
            else:
                last_ts_str = pos.get("last_checked_ts") or pos.get("entry_time")
                from_ts = pd.Timestamp(last_ts_str).tz_localize(None).to_pydatetime() - timedelta(minutes=2)
                df_opt, _, _, _ = get_real_only_candle_feed(
                    self.feed or self.smart_api,
                    today_date,
                    k_str,
                    o_type,
                    underlying="NIFTY",
                    from_ts=from_ts,
                    to_ts=ist_now + timedelta(minutes=1),
                    expiry_rank=int(pos.get("expiry_rank", 1)),
                    contract=pos.get("contract"),
                )
            if df_opt is None or df_opt.empty:
                return
            if candles_override is None and not (force_eod and pd.Timestamp(ist_now).time() >= dtime(15, 30)):
                df_opt = df_opt.copy()
                if "timestamp" in df_opt.columns and df_opt.index.name != "timestamp":
                    df_opt["timestamp"] = pd.to_datetime(df_opt["timestamp"]).dt.tz_localize(None)
                    df_opt = df_opt.set_index("timestamp", drop=False)
                else:
                    df_opt.index = pd.to_datetime(df_opt.index).tz_localize(None)
                closed_cutoff = pd.Timestamp(ist_now).tz_localize(None).floor("min")
                df_opt = df_opt[df_opt.index < closed_cutoff]
                if df_opt.empty:
                    return
            closed = step_option_position_on_bars(pos, df_opt, today_date, force_eod=force_eod)
            if closed and pos.get("entry_order"):
                pos["pending_exit"] = {"reason": closed["exit_reason"], "reference": closed["exit_p"] / (1-config.SLIPPAGE_PCT),
                                       "triggered_at": get_ist_now().isoformat()}
                self.save_active_positions()
                self._check_depth_exit(slot_key, pos, get_ist_now())
                return
            if closed is None:
                self.save_active_positions()
                return

            self._finish_portfolio_exit(slot_key, pos, closed)
            return

        if force_eod or df_nifty is None or df_nifty.empty:
            return
        if self.daily_trade_count.get(slot_key, 0) >= 1:
            return
        if self._active_option_count() >= config.PORTFOLIO_MAX_SLOTS:
            return

        if live and (not self.broker or paused() or force_eod):
            return
        eff_lag = None if self.replay_mode else max_entry_lag_mins
        if live:
            eff_lag = config.PAPER_MAX_ENTRY_SECONDS / 60
            ist_now = get_ist_now()
        signal_api = self.feed if live and self.feed else self.smart_api
        if slot_key == "p1":
            new_pos = evaluate_p1_entry(signal_api, df_nifty, today_date, ist_now, candles_override=candles_override, signal_only=live, max_entry_lag_mins=eff_lag)
        elif slot_key == "p3":
            new_pos = evaluate_p3_entry(signal_api, df_nifty, today_date, ist_now, candles_override=candles_override, signal_only=live, max_entry_lag_mins=eff_lag)
        elif slot_key == "p2":
            if self.book in ("B", "E") and self.swing_exit_day == today_date:
                return "Pause after P2/P3 exit today"
            new_pos = evaluate_p2_entry(
                signal_api, df_nifty, today_date, ist_now,
                p3_entered_today=(self.book != "E" and self.p3_entered_today_date == today_date),
                candles_override=candles_override,
                signal_only=live, max_entry_lag_mins=eff_lag,
            )
        elif slot_key == "p4":
            new_pos = evaluate_p4_entry(signal_api, df_nifty, today_date, ist_now, candles_override=candles_override, signal_only=live, max_entry_lag_mins=eff_lag)
        else:
            new_pos = None

        if new_pos is None:
            return
        # Exit monitoring continues while a missing strike is repaired.
        if slot_key == "p2" and self.book in ("B","E") and self.swing_exit_day == today_date:
            return "Pause after P2/P3 exit today"

        if eff_lag is not None:
            lag = pd.Timestamp(ist_now).tz_localize(None) - pd.Timestamp(new_pos["entry_time"]).tz_localize(None)
            if lag > timedelta(minutes=eff_lag):
                return

        if live:
            if self.risk:
                block = self.risk.refresh(self, get_ist_now())
                if block:
                    return block
                if slot_key == "p3":
                    new_pos["protect_p3"] = self.capital + (self.risk.booked_pnl if self.nine else self.risk.state["realized"]) < 53000
            new_pos["book"] = self.book
            new_pos["slot_key"] = slot_key
            from contextlib import nullcontext
            with self.nine.cash if self.nine else nullcontext():
                free = self.nine.free() if self.nine else self._available_option_equity() - self._deployed_option_capital()
                if self.nine:
                    from src.paper_execution import final_e_lots
                    if not self.risk or self.risk.booked_pnl is None:
                        return "Final E realized equity unavailable"
                    equity = round(self.capital + self.risk.booked_pnl, 2)
                    new_pos.update(sizing_equity=equity, lots=final_e_lots(equity))
                order = self.broker.execute(new_pos, "BUY", new_pos["entry_p"], free_cash=free)
                if order is None:
                    return self.broker.last_rejection or "Paper entry rejected"
                apply_entry(new_pos, order)
                self.active_positions[slot_key] = new_pos
                self._track_open(slot_key,new_pos)
                self.save_active_positions()
        if not live:
            entry_chg_est = option_charges(float(new_pos["cost"]), 0.0, today_date.strftime("%Y-%m-%d"), legs=1)
            new_pos["reserve"] = round(float(new_pos["cost"]) + float(entry_chg_est), 2)
        if not live and self._deployed_option_capital() + float(new_pos["reserve"]) > self._available_option_equity():
            print(f"[BUDGET] Skipping {slot_key.upper()}: reserve INR {new_pos['reserve']:.0f} exceeds free option pool.")
            return

        self.daily_trade_count[slot_key] = self.daily_trade_count.get(slot_key, 0) + 1
        if slot_key == "p3":
            self.p3_entered_today_date = today_date

        args = (slot_key,new_pos,spot,today_date)
        if self.notifications is not None:
            self.notifications.append((self,args))
            return "Filled"
        return self._notify_entry(*args)

    def _notify_entry(self,slot_key,new_pos,spot,today_date):
        sl_pct_eff = round((new_pos["entry_p"] - new_pos["sl_p"]) / max(1e-6, new_pos["entry_p"]), 4)
        tp_pct_eff = round((new_pos["tp_p"] - new_pos["entry_p"]) / max(1e-6, new_pos["entry_p"]), 4)
        try:
            new_pos["entry_alert_accepted"] = send_trade_entry_alert(
                portfolio=self.book,
                qty=new_pos.get("lot_size",self.lot_size)*new_pos.get("lots",1),
                strategy=new_pos["strategy_name"],
                spot=spot,
                strike=str(new_pos.get("symbol") or new_pos["strike"]),
                opt_type=new_pos["opt_type"],
                entry_p=new_pos["entry_p"],
                sl_p=new_pos["sl_p"],
                tp_p=new_pos["tp_p"],
                capital_used=new_pos["cost"],
                time_str=pd.Timestamp(new_pos["entry_time"]).strftime("%H:%M:%S"),
                data_feed=new_pos.get("feed", "Real Option Tick"),
                date_str=today_date.strftime("%Y-%m-%d"),
                signal_time=new_pos.get("signal_time"),
                win_target_pct=tp_pct_eff,
                lose_stop_pct=sl_pct_eff,
                max_hold_days=int(new_pos.get("max_hold_days", 0)),
            )
        except Exception as e:
            print(f"[WARN] Failed to send {slot_key.upper()} entry alert: {e}")
        self.on_trade_entry(slot_key, new_pos["strategy_name"], new_pos)
        return "Filled"

    def run_replay_demonstration(self):
        """Simulates Portfolio P1-P4 on the latest recorded NIFTY session using real cached options only."""
        print("=" * 85)
        print("   P1-P4 CONFIG B SIGNAL DIAGNOSTIC ONLY · NO FINAL E FILLS OR RISK STATE")
        print("=" * 85)
        df_n = pd.read_csv("data/nifty_1min_real.csv") if os.path.exists("data/nifty_1min_real.csv") else pd.DataFrame()
        if df_n.empty:
            print("[ERROR] No NIFTY candle data for demonstration.")
            return

        df_n["timestamp"] = pd.to_datetime(df_n["timestamp"]).dt.tz_localize(None)
        last_date = df_n["timestamp"].dt.date.max()
        cutoff_date = last_date - timedelta(days=110)
        df_n = df_n[df_n["timestamp"].dt.date >= cutoff_date].copy()
        replay_now = datetime.combine(last_date, dtime(15, 29))
        self.replay_mode = True
        print(f"Testing latest recorded market session: {last_date} (zero BSM / synthetic fallback)")
        p4_pos = evaluate_p4_entry(self.smart_api, df_n, last_date, replay_now)
        p1_pos = evaluate_p1_entry(self.smart_api, df_n, last_date, replay_now)
        p3_pos = evaluate_p3_entry(self.smart_api, df_n, last_date, replay_now)
        p2_pos = evaluate_p2_entry(self.smart_api, df_n, last_date, replay_now, p3_entered_today=False)

        print(f"\n[PORTFOLIO EVALUATION RESULTS FOR {last_date}]")
        print(f"P4 (10M Morning Pullback-Reclaim)      : {'SIGNAL @ ' + p4_pos['symbol'] if p4_pos else 'No Signal / No Real Cached Opt'}")
        print(f"P1 (15M Afternoon SuperTrend+VWAP)     : {'SIGNAL @ ' + p1_pos['symbol'] if p1_pos else 'No Signal / No Real Cached Opt'}")
        print(f"P3 (Daily IBS 3D Next-Wk Swing)        : {'SIGNAL @ ' + p3_pos['symbol'] if p3_pos else 'No Signal / No Real Cached Opt'}")
        print(f"P2 (14:59 EMA20 1D Swing)     : {'SIGNAL @ ' + p2_pos['symbol'] if p2_pos else 'No Signal / No Real Cached Opt'}")


    def process_live_strategy_2(self, df_all: pd.DataFrame, today_date, ist_now, spot: float):
        """
        Real-time live position tracking and entry engine for Strategy 2 (Paper Trade Only):
        Nifty 1M Pullback Option Scalper (formerly Strategy 3 / 4).
        - Morning Bias at 09:20-09:30 AM (VWAP + EMA 9/21 alignment)
        - Entry on EMA 21 Pullback bounce with confirmation
        - Target: +10.0%, SL: -11.5%
        - Single-Loss Kill Switch: exactly 1 loss stops S2 for the day
        - Max 4 wins per day, 10-minute cooldown
        """
        pos = self.active_positions.get("s2")

        if pos is not None:
            c_opt = pos.get("contract")
            cur_p = pos["entry_p"]
            high_p = pos.get("high_p", cur_p)
            low_p = pos.get("low_p", cur_p)

            # Check instant live LTP from Angel One SmartAPI
            live_p_found = False
            if self.smart_api and c_opt and c_opt.get("token"):
                try:
                    ltp_res = self.smart_api.ltpData(c_opt.get("exch_seg", "NFO"), c_opt["symbol"], str(c_opt["token"]))
                    if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                        cur_p = round(float(ltp_res["data"]["ltp"]), 2)
                        high_p = max(high_p, cur_p)
                        low_p = min(low_p, cur_p)
                        pos["high_p"] = high_p
                        pos["low_p"] = low_p
                        live_p_found = True
                except Exception:
                    pass

            exit_triggered = False
            exit_p = cur_p
            exit_reason = ""

            # Check candle sequence first (strict conservative risk-first order)
            if self.smart_api and c_opt:
                df_opt = fetch_real_option_candles(self.smart_api, c_opt, pos["entry_time"], ist_now)
                if not df_opt.empty:
                    df_opt = df_opt[(df_opt.index > pos["entry_time"]) & (df_opt.index < pd.Timestamp(ist_now).floor("min"))]
                    for _, c_row in df_opt.iterrows():
                        if float(c_row["low"]) <= pos["sl_p"]:
                            exit_triggered = True
                            exit_p = round(pos["sl_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                            exit_reason = f"SL Hit (-{config.S2_SL_PCT * 100:.1f}%)"
                            break
                        elif float(c_row["high"]) >= pos["target_p"]:
                            exit_triggered = True
                            exit_p = round(pos["target_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                            exit_reason = f"Target Hit (+{int(config.S2_TARGET_PCT * 100)}%)"
                            break
                    if not exit_triggered and not live_p_found and not df_opt.empty:
                        cur_p = float(df_opt.iloc[-1]["close"])
                        live_p_found = True

            # If no candle triggered, check latest real-time tick (LTP) or BSM fallback
            if not exit_triggered:
                if not live_p_found:
                    t_exp_years = max(1e-4, compute_calendar_dte(ist_now) / 365.0)
                    cur_p = black_scholes_price(spot, pos["strike"], t_exp_years, config.RISK_FREE_RATE, 0.14, pos["opt_type"])

                if cur_p <= pos["sl_p"]:
                    exit_triggered = True
                    exit_p = round(pos["sl_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                    exit_reason = f"SL Hit (-{config.S2_SL_PCT * 100:.1f}%)"
                elif cur_p >= pos["target_p"]:
                    exit_triggered = True
                    exit_p = round(pos["target_p"] * (1.0 - config.SLIPPAGE_PCT), 2)
                    exit_reason = f"Target Hit (+{int(config.S2_TARGET_PCT * 100)}%)"
                elif ist_now.time() >= dtime(15, 5):
                    exit_triggered = True
                    exit_p = round(cur_p * (1.0 - config.SLIPPAGE_PCT), 2)
                    exit_reason = "EOD Squareoff (15:05)"

            if exit_triggered:
                gross = (exit_p - pos["entry_p"]) * self.lot_size
                charges = option_charges(pos["entry_p"] * self.lot_size, exit_p * self.lot_size, today_date)
                net = round(gross - charges, 2)

                tr_log = {
                    "date": str(today_date),
                    "strategy": "Strategy 2: Nifty 1M Pullback Scalper",
                    "leg": pos["opt_type"],
                    "strike": pos["symbol"],
                    "entry_time": pos["entry_time"].strftime("%H:%M:%S") if hasattr(pos["entry_time"], "strftime") else str(pos["entry_time"]),
                    "exit_time": ist_now.strftime("%H:%M:%S"),
                    "entry_p": pos["entry_p"],
                    "exit_p": exit_p,
                    "cost": pos["cost"],
                    "capital_used": pos["cost"],
                    "gross_pnl": round(gross, 2),
                    "charges": charges,
                    "net_pnl": net,
                    "exit_reason": exit_reason,
                    "data_feed": pos.get("data_feed", "Angel One Real Traded")
                }

                if net <= 0:
                    self.daily_loss_count["s2"] += 1

                try:
                    tr_log["exit_alert_accepted"] = send_trade_exit_alert(
                        strategy="Strategy 2: Nifty 1M Pullback Scalper",
                        exit_reason=exit_reason,
                        gross_pnl=round(gross, 2),
                        charges=charges,
                        net_pnl=net,
                        details=f"{pos['symbol']} (Paper Only) | Entry: ₹{pos['entry_p']:.2f} -> Exit: ₹{exit_p:.2f}",
                        time_str=ist_now.strftime("%H:%M:%S"),
                        date_str=str(today_date),
                        entry_time=str(tr_log["entry_time"]),
                        strike=str(pos["symbol"])
                    )
                except Exception as e:
                    print(f"[WARN] Failed to send S2 exit alert: {e}")

                self.on_trade_exit("s2", "Strategy 2: Nifty 1M Pullback Scalper", tr_log)
                self.cooldown_until["s2"] = ist_now + timedelta(minutes=config.S2_COOLDOWN_MINS)
                return

        else:
            if not config.S2_ENABLED:
                return
            if config.S2_SKIP_TUESDAY and today_date.weekday() == 1:
                return
            if self.daily_loss_count.get("s2", 0) >= config.S2_MAX_LOSSES:
                return
            if self.daily_trade_count.get("s2", 0) >= config.S2_MAX_WINS:
                return
            if self.cooldown_until.get("s2") and ist_now < self.cooldown_until["s2"]:
                return
            if self._active_option_count() >= config.MAX_CONCURRENT_POSITIONS:
                return

            s2_start_h, s2_start_m = map(int, config.S2_START_TIME.split(":"))
            s2_cut_h, s2_cut_m = map(int, config.S2_ENTRY_CUTOFF.split(":"))

            if ist_now.time() < dtime(s2_start_h, s2_start_m) or ist_now.time() > dtime(s2_cut_h, s2_cut_m):
                return
            if df_all.empty:
                return

            from src.strategies.nifty_1m_scalper import compute_indicators, determine_morning_bias, check_pullback_trigger

            # Warm up indicators across continuous recent candles (last 1500 1-min bars)
            warmup_bars = df_all.tail(1500).copy()
            df_ind = compute_indicators(warmup_bars)
            day_bars = df_ind[df_ind["timestamp"].dt.date == today_date].copy().sort_values("timestamp").reset_index(drop=True)
            if len(day_bars) < 5:
                return

            curr_row = day_bars.iloc[-1]
            prev_row = day_bars.iloc[-2] if len(day_bars) >= 2 else curr_row

            bias = determine_morning_bias(day_bars)
            if bias == 0:
                return

            if not check_pullback_trigger(curr_row, prev_row, bias):
                return

            opt_type = "CE" if bias == 1 else "PE"
            entry_spot = float(curr_row["close"])
            candle_ts = pd.to_datetime(curr_row["timestamp"]).to_pydatetime()

            # Allow 3 minutes grace so minor poll drift never drops a valid pullback bounce
            if ist_now - candle_ts > timedelta(minutes=3):
                return
            strike, df_opt, sym, feed_label, opt_entry_p, opt_cost = select_dynamic_affordable_strike(
                self.smart_api, today_date, entry_spot, opt_type, "NIFTY", day_bars, entry_ts=candle_ts, max_budget=config.S2_MAX_BUDGET
            )

            if df_opt.empty:
                return

            chosen_c_opt = get_active_option_contract(today_date, strike, opt_type, underlying="NIFTY") if self.smart_api else None
            entry_p = opt_entry_p if opt_entry_p > 0 else round(float(df_opt.iloc[-1]["close"]) * (1.0 + config.SLIPPAGE_PCT), 2)
            cost = opt_cost if opt_cost > 0 else round(entry_p * self.lot_size, 2)

            if cost > config.S2_MAX_BUDGET:
                return

            total_deployed = self._deployed_option_capital()
            if (total_deployed + cost) > config.INITIAL_CAPITAL:
                return

            target_p = round(entry_p * (1.0 + config.S2_TARGET_PCT), 2)
            sl_p = round(entry_p * (1.0 - config.S2_SL_PCT), 2)

            sym_str = chosen_c_opt["symbol"] if chosen_c_opt else (sym if sym else f"NIFTY{strike}{opt_type}")

            decision_time = get_ist_now()
            pos_data = {
                "signal_time": candle_ts.isoformat(),
                "entry_time": decision_time,
                "spot_entry": entry_spot,
                "strike": strike,
                "opt_type": opt_type,
                "symbol": sym_str,
                "entry_p": entry_p,
                "cost": cost,
                "target_p": target_p,
                "sl_p": sl_p,
                "contract": chosen_c_opt,
                "high_p": entry_p,
                "low_p": entry_p,
                "data_feed": feed_label,
                "paper_only": True,
            }

            print(f"[S2 PAPER ENTRY] Pullback bounce triggered at {candle_ts.strftime('%H:%M:%S')}! BUY {sym_str} @ Rs {entry_p:.2f}")

            try:
                pos_data["entry_alert_accepted"] = send_trade_entry_alert(
                    strategy="Strategy 2: Nifty 1M Pullback Scalper",
                    spot=entry_spot,
                    opt_type=opt_type,
                    strike=str(sym_str),
                    entry_p=entry_p,
                    ce_str=sym_str if opt_type == "CE" else "",
                    pe_str=sym_str if opt_type == "PE" else "",
                    ce_p=entry_p if opt_type == "CE" else 0.0,
                    pe_p=entry_p if opt_type == "PE" else 0.0,
                    tot_cost=cost,
                    win_target_pct=config.S2_TARGET_PCT,
                    lose_stop_pct=config.S2_SL_PCT,
                    max_hold_mins=25,
                    time_str=decision_time.strftime("%H:%M:%S"),
                    qty=self.lot_size,
                    date_str=str(today_date)
                )
            except Exception as e:
                print(f"[WARN] Failed to send S2 entry alert: {e}")

            self.on_trade_entry("s2", "Strategy 2: Nifty 1M Pullback Scalper", pos_data)

    # Backwards-compatible method aliases
    process_live_strategy_3 = process_live_strategy_2
    process_live_strategy_4 = process_live_strategy_2

    def run(self):
        """Master execution entry point."""
        now = get_ist_now()

        # Offline / Replay test
        if hasattr(self, "replay_mode") and self.replay_mode:
            print("[MODE] Running offline demonstration / replay test...")
            self.run_replay_demonstration()
            return

        print(f"\n[STARTUP] Option Trading Engine Initialized at {now.strftime('%Y-%m-%d %H:%M:%S')} IST.")
        if self.target_strategy in ("portfolio","options","all","p1","p2","p3","p4"):
            if self.target_strategy != "portfolio":
                raise RuntimeError("Use --strategy portfolio for Final E paper trading")
            self.enable_final_e()
        authenticated = bool(self.broker) or self.connect_angel_one()
        if self.target_strategy == "portfolio" and (not authenticated or not self.broker):
            raise RuntimeError("Paper portfolio requires authenticated market data")
        if not self.receipt:
            retry_pending_alerts()

        # Start interactive Telegram listener daemon in background
        try:
            self.tg_thread, self.tg_stop = start_interactive_bot_daemon(api=self.broker.depth if self.parallel else self.smart_api)
            print("[SUCCESS] Interactive Telegram bot listener daemon started.")
        except Exception as e:
            print(f"[WARN] Could not start interactive Telegram bot daemon: {e}")

        from src.utils.market_calendar import get_nse_holiday_name, get_next_trading_day
        holiday_name = get_nse_holiday_name(now.date())
        if holiday_name:
            print(f"[NSE HOLIDAY] Today ({now.strftime('%d-%b-%Y')}) is an official NSE Trading Holiday: {holiday_name}. Markets are closed.")
            next_day = get_next_trading_day(now.date())
            mark_day_as_audited(str(now.date()))
            send_telegram_alert(
                f"🏛️ *NSE TRADING HOLIDAY NOTICE*\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📅 *Date:* {now.strftime('%d-%b-%Y')}\n"
                f"🎉 *Occasion:* {holiday_name}\n"
                f"🛡️ *Bot Status:* Sleeping. No trades will be taken today.\n"
                f"⏰ *Next Session:* Resumes {next_day.strftime('%A, %d-%b-%Y')} at 09:15 AM IST.\n"
                f"━━━━━━━━━━━━━━━━━━━━━━",
                alert_key=f"HOLIDAY:{now.strftime('%Y-%m-%d')}"
            )
            return

        if self.is_market_open_now():
            print("[MARKET STATUS] Live NSE market is OPEN right now.")
            self.run_live_loop()
        else:
            if now.weekday() in [5, 6]:
                print(f"[MARKET CLOSED] Today is {now.strftime('%A')} (NSE Weekend). Markets are closed.")
                print("Running demonstration replay on the latest available market session...")
                self.run_replay_demonstration()
            elif now.time() < dtime(9, 15):
                print(f"[PRE-MARKET] Current time is {now.strftime('%H:%M:%S')} IST. Market opens at 09:15:00 AM IST.")
                waited = self.wait_for_market_open()
                if waited:
                    self.run_live_loop()
                else:
                    print("Early standby window exceeded. Replay test:")
                    self.run_replay_demonstration()
            else:
                print(f"[POST-MARKET] Current time is {now.strftime('%H:%M:%S')} IST (after 15:25 IST market close).")
                print("Performing end-of-day session audit and reconciliation...")
                self.init_today_state(now.date())
                self.run_eod_accounting()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NIFTY Options Portfolio (P1-P4) + Futures (F1) Live Paper Trading Bot")
    parser.add_argument(
        "--strategy",
        type=str,
        default="portfolio",
        choices=["all", "options", "futures", "portfolio", "p1", "p2", "p3", "p4", "s1", "s2", "f1"],
        help="Strategy to trade (default: portfolio)",
    )
    parser.add_argument("--replay", action="store_true", help="Run offline replay on latest recorded day instead of live loop")
    parser.add_argument("--handoff-time", type=str, default=None, help="Optional HH:MM IST graceful exit before CI timeout (skips premature EOD)")
    parser.add_argument("--max-runtime-mins", type=int, default=None, help="Optional max runtime in minutes before graceful CI handoff")
    args = parser.parse_args()

    handoff_dt = None
    if args.handoff_time:
        hh, mm = map(int, args.handoff_time.split(":"))
        handoff_dt = dtime(hh, mm)

    trader = LivePaperTrader(target_strategy=args.strategy, handoff_time=handoff_dt, max_runtime_mins=args.max_runtime_mins)
    if args.replay:
        trader.replay_mode = True
    try:
        trader.run()
    finally:
        if trader.health_monitor:
            trader.health_monitor.finish()
        if trader.broker:
            trader.broker.depth.close()


# Backwards-compatible class aliases
LiveTriPaperTrader = LivePaperTrader
LiveQuadPaperTrader = LivePaperTrader
