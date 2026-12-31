"""Hybrid F1 paper lane. Dedicated position, candles and cursor, one session owner."""
from __future__ import annotations
from src.utils.journal_manager import _normalize_hms, _get_ist_now
from datetime import date,datetime,timedelta,timezone,time as dtime
from pathlib import Path
from typing import Any, Dict
from concurrent.futures import ThreadPoolExecutor
import os,time,csv,json
import pandas as pd
import numpy as np
from config import config,futures_charges
from src.data.paper_depth import ist_now
from src.paper_execution import paused
from .book_audit import attach, capture
from src.data.real_option_feed import get_active_futures_contract
from src.data.history_gate import history, purpose
from src.notifications.notifier import send_futures_entry_alert,send_futures_exit_alert
from src.strategies.f1_hybrid import step_hybrid_f1,_build_closed_trade_record
from src.utils.journal_manager import load_futures_state,save_futures_state,get_futures_journal_path
DATA_DIR="data"
CANDLE_FILE="data/hybrid_spot.csv"
FUTURES_CANDLE_FILE="data/nifty_fut_1min_real.csv"
POSITION=Path("data/hybrid_position.json")

def futures_paper_equity() -> float:
    """Rebuild the isolated F1 pool from booked forward-paper results."""
    path = get_futures_journal_path()
    if not os.path.exists(path):
        return config.FUTURES_INITIAL_CAPITAL
    rows = pd.read_csv(path)
    if "record_type" in rows:
        rows = rows[rows["record_type"] == "forward_paper"]
    net = pd.to_numeric(rows["net_pnl"], errors="raise")
    if net.isna().any() or net.isin([float("inf"), -float("inf")]).any():
        raise ValueError("Invalid F1 journal P&L")
    return round(config.FUTURES_INITIAL_CAPITAL + float(net.sum()), 2)


def log_futures_trade_to_journal(trade_res: Dict[str, Any]):
    """
    Appends a closed Futures F1 trade to data/futures_journal.csv without duplicates,
    preserving separate Futures capital metrics and refreshing trade_journal.md.
    """
    fut_csv = get_futures_journal_path()
    os.makedirs(os.path.dirname(fut_csv) or DATA_DIR, exist_ok=True)
    df_f = pd.DataFrame()
    if os.path.exists(fut_csv):
        try:
            df_f = pd.read_csv(fut_csv)
        except Exception as exc:
            raise ValueError("Cannot read existing futures journal") from exc

    exit_date = str(trade_res.get("exit_date") or trade_res.get("date") or _get_ist_now().date())
    entry_date = str(trade_res.get("entry_date") or exit_date)
    entry_t = _normalize_hms(trade_res.get("entry_time", ""))
    exit_t = _normalize_hms(trade_res.get("exit_time", ""))
    direction = str(trade_res.get("direction") or trade_res.get("leg") or "LONG").upper()
    symbol = str(trade_res.get("symbol") or trade_res.get("strike") or "NIFTYFUT")

    if not df_f.empty and "exit_date" in df_f.columns:
        dup = df_f[
            (df_f["entry_date"].astype(str) == entry_date)
            & (df_f["entry_time"].astype(str) == entry_t)
            & (df_f["exit_date"].astype(str) == exit_date)
            & (df_f["exit_time"].astype(str) == exit_t)
            & (df_f["direction"].astype(str).str.upper() == direction)
        ]
        if not dup.empty:
            return

    row = {
        "date": exit_date,
        "entry_date": entry_date,
        "exit_date": exit_date,
        "strategy": str(trade_res.get("strategy", config.F1_STRATEGY_NAME)),
        "direction": direction,
        "symbol": symbol,
        "entry_time": entry_t,
        "exit_time": exit_t,
        "entry_p": round(float(trade_res.get("entry_p", 0.0)), 2),
        "exit_p": round(float(trade_res.get("exit_p", 0.0)), 2),
        "sl_p": round(float(trade_res.get("sl_p", 0.0)), 2),
        "capital_used": round(float(trade_res.get("cost", trade_res.get("capital_used", config.FUTURES_MARGIN_PER_LOT))), 2),
        "lots": int(trade_res.get("lots", config.FUTURES_LOTS)),
        "lot_size": int(trade_res.get("lot_size", config.LOT_SIZE)),
        "gross_pnl": round(float(trade_res.get("gross_pnl", 0.0)), 2),
        "charges": round(float(trade_res.get("charges", 0.0)), 2),
        "net_pnl": round(float(trade_res.get("net_pnl", 0.0)), 2),
        "exit_reason": str(trade_res.get("exit_reason", "")),
        "data_feed": str(trade_res.get("data_feed", "Angel One Real Futures")),
        "quoted_net_pnl": trade_res.get("quoted_net_pnl"),
        "entry_depth": json.dumps(trade_res.get("entry_depth")),
        "exit_depth": json.dumps(trade_res.get("exit_depth")),
        "entry_alert_accepted": trade_res.get("entry_alert_accepted"),
        "exit_alert_accepted": trade_res.get("exit_alert_accepted"),
        "record_type": trade_res.get("record_type", "forward_paper"),
        "signal_time": trade_res.get("signal_time", ""),
    }

    df_f = pd.concat([df_f, pd.DataFrame([row])], ignore_index=True)
    df_f.sort_values(by=["exit_date", "exit_time"], inplace=True)
    df_f.to_csv(fut_csv + ".tmp", index=False)
    os.replace(fut_csv + ".tmp", fut_csv)



def live_start(existing, saved, now):
    """Reuse a reconciled prior close only when every required minute exists."""
    from src.utils.market_calendar import get_next_trading_day
    opening = now.replace(hour=9,minute=15,second=0,microsecond=0)
    if (now < opening or saved.time()!=dtime(15,25)
            or get_next_trading_day(saved.date())!=now.date()):
        return saved
    prior = existing[existing.timestamp.between(saved,saved+timedelta(minutes=4))]
    if not pd.DatetimeIndex(prior.timestamp).equals(pd.date_range(saved,periods=5,freq="min")):
        return saved
    try:
        bars=prior[["open","high","low","close"]].to_numpy(dtype=float)
        if (np.isfinite(bars).all() and (bars>0).all()
                and (bars[:,1]>=bars.max(axis=1)).all() and (bars[:,2]<=bars.min(axis=1)).all()):
            return opening
    except (ValueError,KeyError):
        pass
    return saved


def sync_and_update_candles(
    api,
    local_file: str = CANDLE_FILE,
    symbol_token: str = "99926000",
    exchange: str = "NSE",
    instrument_name: str = None,
    lookback_days: int = 5,
    refresh_overlap: bool = False,
    tape=None,
) -> pd.DataFrame:
    os.makedirs(os.path.dirname(local_file), exist_ok=True)
    df_existing = pd.DataFrame()
    last_dt = None

    if os.path.exists(local_file):
        try:
            df_existing = pd.read_csv(local_file)
            if not df_existing.empty and "timestamp" in df_existing.columns:
                df_existing["timestamp"] = pd.to_datetime(df_existing["timestamp"], errors="coerce").dt.tz_localize(None)
                df_existing.dropna(subset=["timestamp"], inplace=True)
                if not df_existing.empty:
                    last_dt = df_existing["timestamp"].max()
        except Exception as e:
            print(f"[WARN] Error reading {local_file}: {e}")

    now = datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)
    now = now.replace(tzinfo=None)
    if last_dt is None:
        from_dt = now - timedelta(days=lookback_days)
    else:
        # Re-read the prior decision interval to repair incomplete overlap bars.
        from_dt = last_dt - timedelta(minutes=15 if refresh_overlap and tape is None else 0)

    saved = None
    if tape and last_dt is not None:
        # Retry both legs from the last *processed* boundary. A successful
        # spot download can run ahead of a failed futures request or vice versa.
        saved = load_futures_state().get("last_1m_bar")
        if saved:
            from_dt = min(from_dt,datetime.fromisoformat(saved))

    if api and (now - from_dt) >= timedelta(minutes=1):
        if tape and last_dt is not None and saved and getattr(getattr(tape,"stream",None),"snap_units",False) is True:
            from_dt = live_start(df_existing,from_dt,now)
        label = instrument_name or ("BankNIFTY" if symbol_token == "99926009" else "NIFTY 50")
        to_str = now.strftime("%Y-%m-%d %H:%M")

        # Chunk ranges <= 14 days so Angel One SmartAPI returns full 1-min history on cold start
        chunks = []
        cursor = from_dt
        while cursor < now:
            chunk_end = min(now, cursor + timedelta(days=14))
            chunks.append((cursor.strftime("%Y-%m-%d %H:%M"), chunk_end.strftime("%Y-%m-%d %H:%M")))
            cursor = chunk_end

        downloaded_parts = []
        print(f"[AUTO-SYNC] Checking market data for new {label} candles from {from_dt.strftime('%Y-%m-%d %H:%M')} to {to_str}...")
        for c_from, c_to in chunks:
            try:
                params = {
                    "exchange": exchange, "symboltoken": str(symbol_token),
                    "interval": "ONE_MINUTE", "fromdate": c_from, "todate": c_to
                }
                res = tape.f1(params) if tape else history.read(api.getCandleData,params,attempts=3)
            except Exception as exc:
                reason = str(exc) if str(exc) in ("F1 awaiting verified opening print",
                    "F1 stream disconnected","missing F1 boundary","incomplete F1 interval",
                    "F1 stream changed") else type(exc).__name__
                if tape:
                    tape.last_deferred=(exchange,reason,c_from,c_to)
                print(f"[WARN] {label} sync deferred ({reason}). Cached through {last_dt}.")
                return df_existing
            if not res or not res.get("status"):
                print(f"[WARN] {label} rejected by feed. Cached through {last_dt}.")
                return df_existing
            if res and res.get("status") and res.get("data"):
                downloaded_parts.append(
                    pd.DataFrame(res["data"], columns=["timestamp", "open", "high", "low", "close", "volume"])
                )

        if downloaded_parts:
            new_bars = pd.concat(downloaded_parts, ignore_index=True)
            new_bars["timestamp"] = pd.to_datetime(new_bars["timestamp"]).dt.tz_localize(None)
            print(f"[AUTO-SYNC] Downloaded {len(new_bars)} live/recent candles for {label}.")

            if not df_existing.empty:
                df_combined = pd.concat([df_existing, new_bars], ignore_index=True)
            else:
                df_combined = new_bars

            df_combined.drop_duplicates(subset=["timestamp"], keep="last" if refresh_overlap else "first", inplace=True)
            df_combined.sort_values("timestamp", inplace=True)
            df_combined.reset_index(drop=True, inplace=True)
            temp = str(local_file)+".tmp"
            df_combined.to_csv(temp, index=False)
            os.replace(temp,local_file)
            print(f"[AUTO-SYNC] Successfully updated {local_file}! Total dataset: {len(df_combined)} candles (Latest: {df_combined['timestamp'].max()}).")
            return df_combined
        else:
            print(f"[WARN] {label} returned no candles. Cached through {last_dt}.")

    return df_existing


def sync_futures_candles(
    api = None,
    target_date: date = None,
    local_file: str = FUTURES_CANDLE_FILE,
    exclude_expiry_today: bool = False,
    tape=None,
) -> tuple[pd.DataFrame, dict]:
    """
    Resolves active front-month NIFTY FUTIDX contract and keeps `data/nifty_fut_1min_real.csv`
    warm and free of contract-switch basis jumps.
    """
    now_ist = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30)).replace(tzinfo=None)
    ref_date = target_date or now_ist.date()
    from src.utils.journal_manager import load_futures_state, save_futures_state
    f_state = load_futures_state()
    contract = None
    held = None
    if tape and not exclude_expiry_today:
        # A master refresh must not delay monitoring an already-held contract.
        held = json.loads(POSITION.read_bytes()).get("f1") or {}
        saved = held.get("contract") or {}
        if (held.get("hybrid_165") and saved.get("symbol")==held.get("symbol")==f_state.get("active_symbol")
                and str(saved.get("token","")).isdigit()
                and str(saved["token"])==str(f_state.get("active_token"))
                and saved.get("expiry_date")==f_state.get("expiry_date")
                and str(saved.get("expiry_date") or "")>=str(ref_date)
                and int(saved.get("lotsize",0))==int(held.get("lot_size",0))>0):
            contract = dict(saved,expiry_date=date.fromisoformat(saved["expiry_date"]))
        # A successful roll can precede the next contract's cache refresh.
        # Never resume the expired symbol just because that download failed.
        elif (held.get("hybrid_165") and saved.get("symbol")==held.get("symbol")
              and str(saved.get("expiry_date",""))>str(ref_date)
              and str(f_state.get("expiry_date",""))<=str(ref_date)):
            exclude_expiry_today=True
    if not contract:
        contract = get_active_futures_contract(ref_date, "NIFTY", exclude_expiry_today=exclude_expiry_today)
        if tape and exclude_expiry_today and held and (not contract or contract["symbol"]!=held["symbol"]):
            raise ConnectionError("Held rollover contract unavailable")

    if contract and str(contract["expiry_date"])[:10] == str(ref_date) and str(f_state.get("expiry_date", ""))[:10] > str(ref_date):
        contract = get_active_futures_contract(ref_date, "NIFTY", exclude_expiry_today=True)
    if contract and api:
        from tempfile import TemporaryDirectory
        prev_sym = f_state.get("active_symbol")
        changed = prev_sym != contract["symbol"]
        kwargs = dict(symbol_token=contract["token"], exchange=contract.get("exch_seg", "NFO"),
                      instrument_name=contract["symbol"], lookback_days=25, refresh_overlap=True)
        if tape:
            tape.watch(contract["token"],contract["lotsize"])
            owner=getattr(tape.depth,"depth",None)
            if owner is not None:owner.watch_priority(contract["token"])
        if changed:
            directory = os.path.dirname(os.path.abspath(local_file))
            os.makedirs(directory, exist_ok=True)
            with TemporaryDirectory(dir=directory) as staging:
                staged = os.path.join(staging, "candles.csv")
                df_fut = sync_and_update_candles(api, local_file=staged, **kwargs)
                if df_fut.empty:
                    return df_fut, contract
                os.replace(staged, local_file)
            f_state.update(active_symbol=contract["symbol"], active_token=str(contract["token"]),
                           expiry_date=str(contract["expiry_date"]))
            save_futures_state(f_state)
            # On the first session after expiry the cold history endpoint
            # omits the forming 09:15 candle. Consume its verified stream
            # open immediately instead of waiting for another five minutes.
        if tape or not changed:
            df_fut = sync_and_update_candles(api, local_file=local_file, tape=tape, **kwargs)
        return df_fut, contract

    if not contract or contract["symbol"] != f_state.get("active_symbol"):
        return pd.DataFrame(), None
    df_local = pd.read_csv(local_file) if os.path.exists(local_file) else pd.DataFrame()
    if not df_local.empty and "timestamp" in df_local.columns:
        df_local["timestamp"] = pd.to_datetime(df_local["timestamp"], errors="coerce").dt.tz_localize(None)
        df_local.dropna(subset=["timestamp"], inplace=True)
    return df_local, contract

def f1_boundary(now):
    return pd.Timestamp(now).tz_localize(None).floor("5min")



class Hybrid:
    def __init__(self,api):
        self.smart_api=api
        # Shift-local observations only. Never change the model's fill clock.
        self.entry_observations=[]
        self.first_boundary=None
        self.active_positions=json.loads(POSITION.read_bytes())
        state=load_futures_state()
        if not state.get("last_1m_bar"):
            raise ValueError("Missing F1 cursor")
        p=self.active_positions.get("f1")
        if p and (not p.get("hybrid_165") or p.get("symbol")!=state.get("active_symbol")):
            raise ValueError("Expected Hybrid 165 position")

    def save_active_positions(self):
        tmp=POSITION.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.active_positions,default=str,allow_nan=False),encoding="utf8")
        tmp.replace(POSITION)

    def on_futures_entry(self,pos):
        pos["strategy_name"]=config.F1_STRATEGY_NAME
        self.active_positions["f1"]=pos
        self.save_active_positions()
        if hasattr(self,"entry_observations"):
            self.entry_observations.append((str(pos.get("entry_time")),ist_now().isoformat()))

    def on_futures_exit(self,tr_log):
        tr_log["record_type"]="forward_paper"
        log_futures_trade_to_journal(tr_log)
        self.active_positions["f1"]=None
        self.save_active_positions()

    def process_live_futures_f1(self, df_fut_1m: pd.DataFrame, today_date, ist_now, contract: dict = None, df_spot_1m=None):
        """
        Real-time & overnight execution engine for Futures F1: Nifty 15M SMA 10/30 Trend.
        - Dedicated INR 3,50,000 capital pool (never blocks Options S1-S2).
        - Persists multi-day overnight positions cleanly via data/hybrid_position.json + data/futures_state.json.
        - Automatically rolls over on monthly expiry day after F1_ROLLOVER_TIME.
        """
        if not config.F1_ENABLED:
            return
        if not config.F1_PAPER_ONLY:
            raise RuntimeError("Hybrid F1 requires paper mode")
        if df_fut_1m is None or df_fut_1m.empty:
            return

        f_state = load_futures_state()
        cur_pos = self.active_positions.get("f1")

        if cur_pos and contract and cur_pos.get("symbol") and contract.get("symbol") != cur_pos["symbol"]:
            self.entries_blocked = True
            self._roll_f1(cur_pos, contract, today_date, ist_now)
            print("[WARN] F1 waiting for candles from the held contract")
            return

        # Pre-upgrade trades still require futures LTP stops.
        live_ltp = None
        if cur_pos and not cur_pos.get("hybrid_165") and self.smart_api and contract and contract.get("token"):
            try:
                ltp_res = self.smart_api.ltpData(contract.get("exch_seg", "NFO"), contract["symbol"], str(contract["token"]))
                if ltp_res and ltp_res.get("status") and ltp_res.get("data") and float(ltp_res["data"].get("ltp", 0)) > 0:
                    live_ltp = round(float(ltp_res["data"]["ltp"]), 2)
            except Exception:
                pass

        last_1m_ts = datetime.fromisoformat(f_state["last_1m_bar"]) if f_state.get("last_1m_bar") else None
        last_15m_ts = datetime.fromisoformat(f_state["last_15m_bar"]) if f_state.get("last_15m_bar") else None

        new_pos, opened_events, closed_events, new_1m_ts, new_15m_ts = step_hybrid_f1(
            df_spot_1m=df_spot_1m, equity=futures_paper_equity(),
            df_fut_1m=df_fut_1m,
            active_pos=cur_pos,
            last_1m_ts=last_1m_ts,
            last_15m_ts=last_15m_ts,
            now_dt=ist_now,
            contract=contract,
            live_ltp=live_ltp,
            allow_entries=not paused() and not getattr(self, "entries_blocked", False)
                and not (str(contract.get("expiry_date"))[:10]==str(today_date)
                         and ist_now.time()>=dtime.fromisoformat(config.F1_ROLLOVER_TIME)),
            live_exit=getattr(self,"late_exit",None),
        )

        if os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX":
            for event in [*opened_events, *closed_events]:
                event["data_feed"] = "Upstox V3 NIFTY spot / futures (165)"
            if opened_events and new_pos:
                new_pos["data_feed"] = "Upstox V3 NIFTY spot / futures (165)"

        def record_entry(entry):
            if getattr(self,"paper_depth",None) is not None:
                attach(self.paper_depth,entry,True,_get_ist_now())
                if new_pos and new_pos.get("signal_time")==entry.get("signal_time"):
                    new_pos["entry_depth"]=entry["entry_depth"]
            self.on_futures_entry(entry)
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
                    pool_capital=entry.get("pool_equity", config.FUTURES_INITIAL_CAPITAL),
                    time_str=e_dt.strftime("%H:%M:%S") if hasattr(e_dt, "strftime") else str(e_dt),
                    date_str=e_dt.strftime("%Y-%m-%d") if hasattr(e_dt, "strftime") else str(today_date),
                )
            except Exception as e:
                print(f"[WARN] Failed to send F1 entry alert: {e}")
        pending_entries = iter(opened_events)
        entry = next(pending_entries, None)
        for tr_close in closed_events:
            if entry and entry["signal_time"] == tr_close.get("signal_time"):
                record_entry(entry)
                entry = next(pending_entries, None)
            if getattr(self,"paper_depth",None) is not None:
                attach(self.paper_depth,tr_close,False,_get_ist_now())
            self.on_futures_exit(tr_close)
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

        if entry is not None and new_pos is not None:
            record_entry(new_pos)
        elif new_pos is not None and not opened_events:
            self.active_positions["f1"] = new_pos
            if cur_pos is None or (
                cur_pos.get("stop_stage") != new_pos.get("stop_stage")
                or cur_pos.get("peak_pts") != new_pos.get("peak_pts")
                or cur_pos.get("high_p") != new_pos.get("high_p")
                or cur_pos.get("low_p") != new_pos.get("low_p")
                or cur_pos.get("be_armed") != new_pos.get("be_armed")
                or cur_pos.get("sl_p") != new_pos.get("sl_p")
            ):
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
            if (new_1m_ts is not None and new_1m_ts!=last_1m_ts
                    and getattr(self,"first_boundary",None) is None):
                from src.data.paper_depth import ist_now as observed_now
                self.first_boundary=(new_1m_ts.isoformat(),observed_now().isoformat())

        # Never open a replacement against a stale decision, even when
        # the afternoon transfer succeeded and the old book remains fresh.
        if new_1m_ts is None or pd.Timestamp(new_1m_ts)!=f1_boundary(ist_now):
            self.entries_blocked=True
        self._roll_f1(self.active_positions.get("f1"), contract, today_date, ist_now)

    def _roll_f1(self, cur_pos, contract, today_date, ist_now):
        """Roll with real quotes and retain the hybrid spot risk state."""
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
                live_roll = os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX"
                cutoff = datetime.combine(exp_dt,dtime(roll_h,roll_m))+timedelta(seconds=60)
                exit_only = paused() or getattr(self, "entries_blocked", False) is True or (live_roll and ist_now>=cutoff)
                cause = "late rollover" if ist_now>=cutoff else "entries paused"
                from src.data.real_option_feed import DiscoveryPending
                try:
                    next_c = None if exit_only else get_active_futures_contract(today_date, "NIFTY", exclude_expiry_today=True)
                except (DiscoveryPending,ConnectionError,TimeoutError,ValueError,RuntimeError):
                    next_c, exit_only, cause = None, True, "contract discovery unavailable"
                if live_roll and not exit_only and (not next_c or next_c.get("symbol")==pos_contract.get("symbol")
                        or str(next_c.get("token"))==str(pos_contract.get("token"))
                        or not str(next_c.get("token","")).isdigit() or not next_c.get("symbol")
                        or not str(next_c.get("lotsize","")).isdigit() or int(next_c["lotsize"])<=0
                        or str(next_c.get("expiry_date",""))[:10]<=str(today_date)):
                    next_c, exit_only, cause = None, True, "no verified replacement"
                if not next_c and os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX":
                    exit_only=True
                if exit_only or (next_c and next_c["symbol"] != pos_contract.get("symbol")):
                    depth = vars(self).get("paper_depth")
                    old_raw = None
                    if depth is None and self.smart_api and pos_contract.get("token"):
                        try:
                            ltp_o = self.smart_api.ltpData(pos_contract.get("exch_seg", "NFO"), pos_contract["symbol"], str(pos_contract["token"]))
                            if ltp_o and ltp_o.get("status") and ltp_o.get("data") and float(ltp_o["data"].get("ltp", 0)) > 0:
                                old_raw = float(ltp_o["data"]["ltp"])
                        except Exception:
                            pass
                    new_raw = None
                    if depth is None and not exit_only and self.smart_api and next_c.get("token"):
                        try:
                            ltp_n = self.smart_api.ltpData(next_c.get("exch_seg", "NFO"), next_c["symbol"], str(next_c["token"]))
                            if ltp_n and ltp_n.get("status") and ltp_n.get("data") and float(ltp_n["data"].get("ltp", 0)) > 0:
                                new_raw = float(ltp_n["data"]["ltp"])
                        except Exception:
                            pass

                    if depth is not None:
                        # Do not wait for new-contract liquidity to reduce risk.
                        book = capture(depth,cur_pos,False,_get_ist_now())
                        old_raw = book.get("price")
                    if depth is None and old_raw is not None and new_raw is None and not exit_only and live_roll:
                        # Never hold an expiring position for lack of a replacement quote.
                        exit_only=True
                        cause="no fresh replacement quote"
                        print("[F1] No fresh next contract quote, exit only")
                    if old_raw is None or (depth is None and not exit_only and new_raw is None):
                        print("[WARN] F1 rollover pending quotes for both contracts")
                        return

                    lot_sz = int(cur_pos.get("lot_size", config.LOT_SIZE))
                    n_lots = int(cur_pos.get("lots", config.FUTURES_LOTS))
                    slip = config.FUTURES_SLIPPAGE_PTS
                    closed = _build_closed_trade_record(
                        cur_pos, old_raw, ist_now, "Monthly Expiry Rollover (Exit)", lot_sz, n_lots, slip
                    )
                    if depth is not None:
                        attach(depth,closed,False,_get_ist_now(),book=book)
                    self.on_futures_exit(closed)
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

                    if exit_only or paused() or (live_roll and _get_ist_now()>=cutoff):
                        self.roll_note="⚠️ F1 expiry · closed only · "+(cause if exit_only else "paused or delayed")
                        print(self.roll_note)
                        return
                    if depth is not None:
                        # A two-sided full-lot book can be fresh without a recent trade.
                        # Never wait for replacement depth before recording the expiry exit.
                        observed = _get_ist_now()
                        replacement = dict(contract=next_c, direction=closed["direction"],
                                           lot_size=int(next_c["lotsize"]),lots=n_lots)
                        new_raw=capture(depth,replacement,True,observed).get("price")
                        if not new_raw and observed+timedelta(seconds=3)<cutoff and not paused():
                            # Exit already committed. Allow one bounded opportunity
                            # for depth to refresh, with no history or LTP fallback.
                            depth.snapshot(str(next_c["token"]),observed)
                            observed=_get_ist_now()
                            new_raw=capture(depth,replacement,True,observed).get("price")
                        if not new_raw or observed>=cutoff:
                            self.roll_note="⚠️ F1 closed · replacement depth missing or late"
                            return
                        ist_now=observed
                    elif live_roll:
                        # Notification and journal writes can outlive a quote.
                        try:
                            fresh=self.smart_api.ltpData("NFO",next_c["symbol"],str(next_c["token"]))
                            new_raw=float(fresh["data"]["ltp"]) if fresh["status"] else 0
                        except Exception:
                            new_raw=0
                        ist_now=_get_ist_now()
                        if not np.isfinite(new_raw) or new_raw<=0 or ist_now>=cutoff:
                            self.roll_note="⚠️ F1 closed · replacement price missing or late"
                            return
                    roll_equity = futures_paper_equity()
                    if not roll_equity >= config.FUTURES_MARGIN_PER_LOT * n_lots:
                        self.roll_note="⚠️ F1 expiry · closed only · insufficient margin"
                        print(self.roll_note)
                        return
                    hybrid = cur_pos.get("hybrid_165", False)
                    basis_diff = 0 if hybrid else new_raw - old_raw
                    direction = str(closed["direction"]).upper()
                    new_entry = round((new_raw + slip) if direction == "LONG" else (new_raw - slip), 2)
                    new_sl = round(float(cur_pos.get("sl_p", 0.0)) + basis_diff, 2)
                    cur_be_trig = float(cur_pos.get("be_trigger_p", 0.0) or 0.0)
                    new_be_trig = round(cur_be_trig + basis_diff, 2) if cur_be_trig > 0 else 0.0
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
                        "init_risk": cur_pos.get("init_risk", 0.0),
                        "be_armed": bool(cur_pos.get("be_armed", False)),
                        "be_trigger_p": new_be_trig,
                        "atr_entry": cur_pos.get("atr_entry", 0.0),
                        "rsi_entry": cur_pos.get("rsi_entry", 50.0),
                        "high_p": new_entry,
                        "low_p": new_entry,
                        "lots": n_lots,
                        "lot_size": new_lot_size,
                        "overnight": True,
                        "data_feed": ("Upstox V3" if os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX" else "Angel One")
                                     + f" Real Futures ({next_c['symbol']} Rollover)",
                    }
                    if hybrid:
                        for field in ("hybrid_165", "spot_entry", "peak_pts", "stop_stage", "sl_p", "be_trigger_p"):
                            new_pos[field] = cur_pos[field]
                        new_pos["pool_equity"] = roll_equity
                        new_sl = new_pos["sl_p"]
                    if depth is not None:
                        observed = _get_ist_now()
                        attach(depth,new_pos,True,observed)
                        if (new_pos["entry_depth"]["status"]!="observed" or observed>=cutoff or paused()):
                            self.roll_note="⚠️ F1 closed · replacement depth missing or late"
                            return
                        px=new_pos["entry_depth"]["price"]
                        new_entry=round(px + (slip if direction=="LONG" else -slip),2)
                        new_pos.update(entry_p=new_entry,high_p=new_entry,low_p=new_entry,entry_time=observed)
                    self.on_futures_entry(new_pos)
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
                            qty=new_lot_size,
                            margin_cost=new_pos["cost"],
                            pool_capital=new_pos.get("pool_equity", config.FUTURES_INITIAL_CAPITAL),
                            time_str=ist_now.strftime("%H:%M:%S"),
                            date_str=str(today_date),
                        )
                    except Exception as e:
                        print(f"[WARN] Failed to send F1 rollover entry alert: {e}")

                    self.roll_note="✅ F1 rolled to "+next_c["symbol"]
                    sync_futures_candles(self.smart_api, today_date, exclude_expiry_today=True)
                    return

def snapshot(trader):
    path = Path("data/futures_journal.csv")
    rows = []
    if path.exists():
        with path.open(encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                if r.get("record_type","forward_paper")=="forward_paper":
                    rows.append(dict(exit=r.get("exit_date") or r["date"],exit_time=r.get("exit_time",""),net=float(r["net_pnl"]),
                                     symbol=r["symbol"],direction=r["direction"]))
    pos = trader.active_positions.get("f1")
    fields = ("symbol","direction","entry_p","sl_p","lots","lot_size","cost","stop_stage","peak_pts")
    return dict(balance=futures_paper_equity(),base=config.FUTURES_INITIAL_CAPITAL,
                cursor=load_futures_state().get("last_1m_bar"),history=rows,
                position={k:pos.get(k) for k in fields} if pos else None)


class Futures:
    """Use the legacy F1 decision and rollover methods against the shared API."""
    def __init__(self,api,store,day,send):
        self.store,self.send = store,send
        self.trader = Hybrid(api)
        self.pool = ThreadPoolExecutor(1)
        self.job = None
        self.boundary = None
        self.next_try = 0
        self.lagging = False
        self.delay_since = None
        self.tape = None

    def late_exit(self, pos):
        from src.paper_execution import sweep
        now=ist_now()
        depth=self.tape.depth.depth
        quote=depth.snapshot(str(pos["contract"]["token"]),now-timedelta(seconds=2),fallback=False)
        if not quote:
            raise ConnectionError("F1 delayed exit requires a fresh book")
        quote.validate(now)
        levels=quote.bids if pos["direction"]=="LONG" else quote.asks
        price,_=sweep(levels,int(pos["lot_size"])*int(pos["lots"]))
        if not price:
            raise ConnectionError("F1 insufficient depth")
        return price,now

    @purpose("F1",0)
    def cycle(self,day):
        api = self.trader.smart_api
        with self.store.lock:
            # Expiry exits must remain possible during a total history outage.
            # Use a fresh held book only. Never add exposure on this path.
            try:
                return self._cycle(day,api)
            except (ConnectionError, TimeoutError, ValueError, OSError, RuntimeError):
                pos=self.trader.active_positions.get("f1")
                now=ist_now()
                if (pos and self.tape and os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX"
                        and now.date()==day and dtime.fromisoformat(config.F1_ROLLOVER_TIME)<=now.time()<dtime(15,30)
                        and str(pos["contract"].get("expiry_date",""))[:10]==str(day)):
                    self.trader.entries_blocked=True
                    self.trader.paper_depth=self.tape.depth.depth
                    self.trader._roll_f1(pos,pos["contract"],day,now)
                    if not self.trader.active_positions.get("f1"):
                        return snapshot(self.trader)
                raise

    def _cycle(self,day,api):
        if self.tape:
            self.tape.last_deferred=None
        spot = sync_and_update_candles(api,CANDLE_FILE,"99926000",refresh_overlap=True,tape=self.tape)
        fut, contract = sync_futures_candles(api,day,tape=self.tape)
        if not contract or fut.empty or spot.empty:
            raise ConnectionError("missing F1 candles")
        now = ist_now()
        cutoff = now.replace(hour=15,minute=25,second=59)
        if os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX" and self.tape:
            self.trader.late_exit = self.late_exit
            self.trader.paper_depth = self.tape.depth.depth
            cutoff = now
            if now.time()>=dtime(15,30):
                raise ConnectionError("F1 closed session")
            self.tape.f1_token=str(contract["token"])
        # Only the verified F1 cursor and account/ownership interlocks govern
        # expiry replacement. An option prefix repair cannot invalidate F1 bars.
        self.trader.entries_blocked = bool(self.store.failed)
        if self.tape and str(contract.get("expiry_date"))[:10]==str(day) and dtime(14,45)<=now.time()<dtime(15,1):
            try:
                nxt=get_active_futures_contract(day,"NIFTY",exclude_expiry_today=True)
                if nxt and str(nxt.get("expiry_date",""))[:10]>str(day):
                    self.tape.depth.depth.watch_priority(str(nxt["token"]))
            except Exception as exc:
                # Optional subscription must never abort a stop/expiry check.
                print("[F1] Replacement pre-subscription deferred",type(exc).__name__)
        self.trader.process_live_futures_f1(fut,day,min(now,cutoff),contract=contract,df_spot_1m=spot)
        current = snapshot(self.trader)
        held = self.trader.active_positions.get("f1")
        if held and now.time() >= dtime.fromisoformat(config.F1_ROLLOVER_TIME):
            expiry = (held.get("contract") or {}).get("expiry_date")
            if expiry and str(expiry)[:10] <= str(day):
                # A fresh cursor alone cannot prove that both roll quotes arrived.
                raise ConnectionError("F1 rollover still pending")
        pos = current["position"]
        if pos and pos["symbol"]==contract["symbol"] and current["cursor"]:
            # Mark only with the open the paper runner has already processed.
            bars = fut.set_index("timestamp") if "timestamp" in fut.columns else fut
            ts = pd.Timestamp(current["cursor"])
            if ts in bars.index and ts>=pd.Timestamp(self.trader.active_positions["f1"]["entry_time"]):
                pos.update(mark=float(bars.loc[ts,"open"]),asof=str(ts)[:16])
        return current

    def collect(self,state):
        job,self.job = self.job,None
        note=getattr(self.trader,"roll_note",None)
        if isinstance(note,str):
            self.trader.roll_note=None
            self.send(note+" · PAPER")
        try:
            current = job.result()
            state["f1"] = current
            if current["cursor"] and pd.Timestamp(current["cursor"])>=self.boundary and pd.Timestamp(current["cursor"]).date()==self.boundary.date():
                log = state.setdefault("f1_observed",{})
                log.setdefault(current["cursor"],ist_now().isoformat())
            if not current["cursor"] or pd.Timestamp(current["cursor"])<self.boundary:
                raise ConnectionError("stale cursor")
            if self.lagging:
                self.send(f"✅ F1 monitoring restored · {current['cursor'][11:16]} IST · PAPER")
            self.lagging = False
            self.delay_since = None
            print("F1 processed",current["cursor"],"lag_s",round((ist_now()-self.boundary).total_seconds(),2))
        except Exception as exc:
            tick=time.monotonic()
            if self.delay_since is None:self.delay_since=tick
            # Retry failed legs within the entry window. The history gate
            # still enforces pacing and the other leg stays cached.
            # Do not leave a ten-second blind interval just before the
            # entry deadline. All history reads still use HistoryGate.
            age=(ist_now()-self.boundary).total_seconds()
            self.next_try=tick+(2 if age<60 else 5)
            reason=str(exc) if str(exc) in ("stale cursor","missing F1 candles","F1 rollover still pending") else type(exc).__name__
            overdue=age>=60
            if not self.lagging and (overdue or tick-self.delay_since>=60 or not isinstance(exc,ConnectionError)):
                self.send(f"⚠️ F1 delayed since {self.boundary:%H:%M} IST · checks at risk · retrying · PAPER")
                self.lagging=True
            print("F1 retry",reason,self.boundary,"lag_s",round(age,2),
                  "leg",getattr(getattr(self,"tape",None),"last_deferred",None))
        self.store.save(state)

    def tick(self,state,now):
        if self.job:
            if not self.job.done():
                return
            self.collect(state)
        # Process every five-minute open. The final 15:25 bar closes overnight.
        start = now.replace(hour=9,minute=15,second=0,microsecond=0)
        last = start.replace(hour=15,minute=25)
        if now<start or time.monotonic()<self.next_try:
            return
        boundary = f1_boundary(min(now,last))
        if now < boundary+timedelta(seconds=9) and not (
                self.tape and self.tape.f1_ready(boundary.to_pydatetime())):
            return
        cursor = state["f1"].get("cursor")
        if cursor and pd.Timestamp(cursor)>=boundary and not self.lagging and self.delay_since is None:
            return
        self.boundary = boundary
        self.job = self.pool.submit(self.cycle,now.date())

    def close(self,state):
        self.pool.shutdown(wait=True)
        if self.job:
            self.collect(state)
