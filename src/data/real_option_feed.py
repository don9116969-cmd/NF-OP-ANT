"""
Real Option Feed Engine for Angel One SmartAPI.
Fetches actual traded 1-minute OHLCV candles for active weekly Nifty option contracts.
"""

import os
import json
import datetime
import calendar
import urllib.request
import tempfile
import threading
from typing import Dict, Optional, Tuple
import numpy as np
import pandas as pd
from src.data.smartapi_client import SmartConnect
from config import config
from src.utils.market_calendar import adjusted_expiry, weekly_expiry

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIP_MASTER_PATH = os.path.join(BASE_DIR, "data", "angel_scrip_master.json")

_SCRIP_CACHE = {}
_MASTER_LOCK = threading.Lock()

class DiscoveryPending(RuntimeError):
    """A paper session has no validated grid yet."""


_MANAGED = False
_READY = threading.Event()
_ENDPOINTS = (
    "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
)


def validate_master(rows):
    if not isinstance(rows, list) or not rows:
        raise ValueError("Invalid instrument list")
    today = (datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(hours=5, minutes=30)).date()
    seen = set()
    expiries = {}
    for row in rows:
        key = (row["name"], row["instrumenttype"])
        if key not in {("NIFTY","OPTIDX"), ("BANKNIFTY","OPTIDX"), ("NIFTY","FUTIDX")}:
            continue
        expiry = datetime.datetime.strptime(row["expiry"], "%d%b%Y").date()
        if expiry < today:
            continue
        token = str(row["token"])
        if (row["exch_seg"] != "NFO" or not token.isdigit() or token in seen
                or int(row["lotsize"]) <= 0 or not row["symbol"].startswith(row["name"])):
            raise ValueError("Invalid NFO contract")
        seen.add(token)
        if key[1] == "OPTIDX" and (float(row["strike"]) <= 0 or not row["symbol"].endswith(("CE","PE"))):
            raise ValueError("Invalid option")
        expiries.setdefault(key,set()).add(expiry)
    if (len(expiries.get(("NIFTY","OPTIDX"),())) < 2 or not expiries.get(("BANKNIFTY","OPTIDX"))
            or not expiries.get(("NIFTY","FUTIDX"))):
        raise ValueError("Incomplete instrument list")
    return rows


def _read_or_download(max_age_hours, *, angel_only=False):
    import time
    try:
        age = time.time() - os.path.getmtime(SCRIP_MASTER_PATH)
        if 0 <= age < min(16, max_age_hours)*3600:
            with open(SCRIP_MASTER_PATH, encoding="utf8") as f:
                rows = validate_master(json.load(f))
                if angel_only or os.getenv("NFOP_DATA_PROVIDER")!="UPSTOX" or rows[0].get("source")=="Upstox NSE":
                    return rows
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    endpoints = () if not angel_only and os.getenv("NFOP_DATA_PROVIDER")=="UPSTOX" else _ENDPOINTS
    for attempt, url in enumerate(endpoints * 2):
        if attempt == 2:
            time.sleep(1)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                content = resp.read()
            rows = validate_master(json.loads(content))
            with tempfile.TemporaryDirectory(dir=os.path.dirname(SCRIP_MASTER_PATH) or ".") as staging:
                temp = os.path.join(staging, "master.json")
                with open(temp, "wb") as f:
                    f.write(content)
                os.replace(temp, SCRIP_MASTER_PATH)
            print("[Contracts] Angel master verified", req.host, len(rows))
            return rows
        except Exception as exc:
            print("[Contracts] download failed", url.split("/")[2], type(exc).__name__, getattr(exc,"code",""))
    if angel_only:
        raise RuntimeError("No verified Angel instrument list")
    # No Angel download available. Use actual NSE exchange IDs, never estimate
    # prices or assume that a display symbol is an exchange token.
    from src.data.upstox_backup import download_directory
    try:
        rows = validate_master(download_directory())
        with tempfile.TemporaryDirectory(dir=os.path.dirname(SCRIP_MASTER_PATH) or ".") as staging:
            temp = os.path.join(staging, "master.json")
            with open(temp, "w", encoding="utf8") as f:
                json.dump(rows, f)
            os.replace(temp, SCRIP_MASTER_PATH)
        print("[Contracts] Upstox NSE directory verified", len(rows))
        return rows
    except Exception as exc:
        print("[Contracts] NSE directory failed", type(exc).__name__)
        if not endpoints and os.getenv("NFOP_ANGEL_BACKUP")=="1":
            return _read_or_download(max_age_hours, angel_only=True)
        raise RuntimeError("No verified instrument list") from exc


def start_discovery(stop, notify, warm=None):
    """Isolate all network waits from exit processing, even during a cold start."""
    global _MANAGED
    _MANAGED = True

    def worker():
        warned = False
        while not stop.is_set():
            try:
                with _MASTER_LOCK:
                    _load_master(16)
                _READY.set()
            except Exception as exc:
                print("[Contracts] discovery deferred", type(exc).__name__)
            if warned == _READY.is_set():
                try:
                    notify("✅ Contract list restored · PAPER" if warned else
                           "⚠️ Contract list unavailable · retrying · saved exit subscriptions retained · PAPER")
                except Exception as exc:
                    print("[Contracts] alert failed", type(exc).__name__)
            if _READY.is_set():
                if (os.getenv("NFOP_DATA_PROVIDER")!="UPSTOX" and _SCRIP_CACHE.get("NIFTY")
                        and _SCRIP_CACHE["NIFTY"][0].get("source")=="Upstox NSE"):
                    try:
                        notify("🟡 Using verified Upstox NSE contract list · Angel quotes · PAPER")
                    except Exception as exc:
                        print("[Contracts] alert failed", type(exc).__name__)
                if warm and not stop.is_set():
                    warm()
                return
            warned = True
            stop.wait(60)
    thread = threading.Thread(target=worker, daemon=True, name="contract-discovery")
    thread.start()
    return thread


def ensure_scrip_master(max_age_hours: int = 168, name: str = "NIFTY") -> list:
    if _MANAGED and not _READY.is_set():
        raise DiscoveryPending("Contract discovery pending")
    # Growth and futures can start their market-data workers simultaneously.
    with _MASTER_LOCK:
        return _load_master(max_age_hours, name)

def _load_master(max_age_hours: int = 168, name: str = "NIFTY") -> list:
    """Ensures local cache of Angel One Scrip Master is fresh and cached in memory."""
    global _SCRIP_CACHE
    target_name = name.upper()
    if target_name in _SCRIP_CACHE:
        return _SCRIP_CACHE[target_name]

    parent_dir = os.path.dirname(SCRIP_MASTER_PATH)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    master = _read_or_download(max_age_hours)

    for idx in ["NIFTY", "BANKNIFTY", "FINNIFTY"]:
        _SCRIP_CACHE[idx] = [d for d in master if d.get("name") == idx and d.get("instrumenttype") == "OPTIDX"]

    return _SCRIP_CACHE.get(target_name, [])

_EXP_MAP_CACHE = {}
_LOOKUP_CACHE = {}
_FUT_SCRIP_CACHE = {}


def ensure_futures_scrip_master(name: str = "NIFTY", max_age_hours: int = 168) -> list:
    """Loads and caches sorted FUTIDX futures contracts for the given underlying from Angel One Scrip Master."""
    global _FUT_SCRIP_CACHE
    target_name = name.upper()
    if target_name in _FUT_SCRIP_CACHE:
        return _FUT_SCRIP_CACHE[target_name]

    # Ensure scrip master file exists and is fresh via ensure_scrip_master
    ensure_scrip_master(max_age_hours=max_age_hours, name=target_name)
    if not os.path.exists(SCRIP_MASTER_PATH):
        return []

    try:
        with open(SCRIP_MASTER_PATH, "r", encoding="utf-8") as f:
            master = json.load(f)
    except Exception:
        return []

    contracts = []
    for d in master:
        if d.get("name") == target_name and d.get("instrumenttype") == "FUTIDX":
            exp_str = d.get("expiry", "")
            try:
                exp_dt = datetime.datetime.strptime(exp_str, "%d%b%Y").date()
            except Exception:
                continue
            contracts.append({
                "token": str(d["token"]),
                "symbol": str(d["symbol"]),
                "expiry": exp_str,
                "expiry_date": exp_dt,
                "exch_seg": d.get("exch_seg", "NFO"),
                "lotsize": int(d.get("lotsize", 65 if target_name == "NIFTY" else 30)),
                "instrumenttype": "FUTIDX",
            })

    contracts.sort(key=lambda c: c["expiry_date"])
    _FUT_SCRIP_CACHE[target_name] = contracts
    return contracts


def get_active_futures_contract(
    target_date: datetime.date,
    underlying: str = "NIFTY",
    exclude_expiry_today: bool = False,
) -> dict:
    """Returns the front-month active FUTIDX contract on or after target_date (skipping today if rolling over)."""
    contracts = ensure_futures_scrip_master(name=underlying)
    for c in contracts:
        exp_dt = c["expiry_date"]
        if exclude_expiry_today and exp_dt <= target_date:
            continue
        if not exclude_expiry_today and exp_dt < target_date:
            continue
        return dict(c)
    return None

def _init_lookup_cache(underlying: str):
    global _EXP_MAP_CACHE, _LOOKUP_CACHE
    if underlying in _LOOKUP_CACHE:
        return
    opts = ensure_scrip_master(name=underlying)
    exp_map = {}
    lookup = {}
    for d in opts:
        exp_str = d.get("expiry")
        if exp_str and exp_str not in exp_map:
            try:
                exp_dt = datetime.datetime.strptime(exp_str, "%d%b%Y").date()
                exp_map[exp_str] = exp_dt
            except Exception:
                pass
        
        sym = d.get("symbol", "")
        opt_type = "CE" if sym.endswith("CE") else ("PE" if sym.endswith("PE") else "")
        if opt_type and exp_str:
            d_strike = float(d.get("strike", 0))
            strike_pt = int(round(d_strike / 100.0))
            exp_dt = exp_map.get(exp_str)
            if exp_dt:
                contract_info = {
                    "token": d["token"],
                    "symbol": d["symbol"],
                    "expiry": exp_str,
                    "expiry_date": exp_dt,
                    "strike": strike_pt,
                    "opt_type": opt_type,
                    "exch_seg": d.get("exch_seg", "NFO"),
                    "lotsize": int(d.get("lotsize") or 0)
                }
                lookup[(exp_str, opt_type, strike_pt)] = contract_info

    # Also index all pre-downloaded contracts from cache directories
    import re
    cache_dirs = [
        os.path.join(BASE_DIR, "data", "real_options_cache"),
        os.path.join(BASE_DIR, "data", "banknifty_options_cache"),
        os.path.join(BASE_DIR, "testing", "data", "real_options_cache")
    ]
    for c_dir in cache_dirs:
        if not os.path.exists(c_dir):
            continue
        for f in os.listdir(c_dir):
            if f.endswith(".csv"):
                base = f[:-4]
            elif f.endswith(".parquet"):
                base = f[:-8]
            else:
                continue
            m = re.match(r"^([A-Z]+)([0-9]{2}[A-Z]{3}[0-9]{2})([0-9]+)(CE|PE)$", base)
            if not m:
                continue
            u, exp_str, strike_str, o_type = m.groups()
            if u != underlying:
                continue
            try:
                exp_dt = datetime.datetime.strptime(exp_str, "%d%b%y").date()
                norm_exp_str = exp_dt.strftime("%d%b%Y").upper()
            except Exception:
                continue
            if norm_exp_str not in exp_map:
                exp_map[norm_exp_str] = exp_dt
            s_pt = int(strike_str)
            key = (norm_exp_str, o_type, s_pt)
            if key not in lookup:
                lookup[key] = {
                    "token": base,
                    "symbol": base,
                    "expiry": norm_exp_str,
                    "expiry_date": exp_dt,
                    "strike": s_pt,
                    "opt_type": o_type,
                    "exch_seg": "NFO",
                    "lotsize": 65 if underlying == "NIFTY" else 30
                }

    _EXP_MAP_CACHE[underlying] = sorted(list(exp_map.items()), key=lambda x: x[1])
    _LOOKUP_CACHE[underlying] = lookup

def get_active_option_contract(target_date: datetime.date, strike: int, opt_type: str, underlying: str = "NIFTY") -> dict:
    """
    Finds the active option contract matching the strike, opt_type, and nearest expiry for NIFTY or BANKNIFTY in O(1) time.
    """
    underlying = underlying.upper()
    _init_lookup_cache(underlying)

    exp_list = _EXP_MAP_CACHE.get(underlying, [])
    if not exp_list:
        return None

    opt_type_upper = opt_type.upper()

    # Find nearest expiry on or after target_date
    valid = [e for e in exp_list if 0 <= (e[1] - target_date).days <= 35]
    if not valid:
        return None
    nearest_exp_str = valid[0][0]

    lookup = _LOOKUP_CACHE.get(underlying, {})
    return lookup.get((nearest_exp_str, opt_type_upper, strike))

OPTIONS_CACHE_DIR = os.path.join(BASE_DIR, "data", "real_options_cache")
BN_LEGACY_CACHE_DIR = os.path.join(BASE_DIR, "data", "banknifty_options_cache")
TEST_CACHE_DIR = os.path.join(BASE_DIR, "testing", "data", "real_options_cache")
os.makedirs(OPTIONS_CACHE_DIR, exist_ok=True)

def load_cached_contract_candles(symbol: str) -> pd.DataFrame:
    """Loads cached 1-minute OHLCV candles for a contract symbol from disk."""
    if not symbol:
        return pd.DataFrame()

    for c_dir in [OPTIONS_CACHE_DIR, BN_LEGACY_CACHE_DIR, TEST_CACHE_DIR]:
        if not os.path.exists(c_dir):
            continue
        p_file = os.path.join(c_dir, f"{symbol}.parquet")
        c_file = os.path.join(c_dir, f"{symbol}.csv")
        candidates = []
        if os.path.exists(p_file):
            candidates.append(("parquet", os.path.getmtime(p_file), p_file))
        if os.path.exists(c_file):
            candidates.append(("csv", os.path.getmtime(c_file), c_file))
        # Prefer newer cache file; on tie prefer parquet
        candidates.sort(key=lambda item: (item[1], 1 if item[0] == "parquet" else 0), reverse=True)
        for kind, _, path in candidates:
            try:
                if kind == "parquet":
                    df = pd.read_parquet(path)
                    if not isinstance(df.index, pd.DatetimeIndex) and "timestamp" in df.columns:
                        df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
                        df.set_index("timestamp", inplace=True)
                else:
                    df = pd.read_csv(path)
                    df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
                    df.set_index("timestamp", inplace=True)
                return df
            except Exception:
                pass

    return pd.DataFrame()

def save_contract_candles_to_cache(symbol: str, df_new: pd.DataFrame):
    """Merges new OHLCV candles with any existing cache and writes to disk."""
    if df_new.empty or not symbol:
        return
    try:
        df_existing = load_cached_contract_candles(symbol)
        if not df_existing.empty:
            df_combined = pd.concat([df_existing, df_new])
            df_combined = df_combined[~df_combined.index.duplicated(keep="last")]
            df_combined.sort_index(inplace=True)
        else:
            df_combined = df_new[~df_new.index.duplicated(keep="last")].sort_index()

        p_file = os.path.join(OPTIONS_CACHE_DIR, f"{symbol}.parquet")
        try:
            df_combined.to_parquet(p_file)
        except Exception:
            pass  # Fall back gracefully if pyarrow/fastparquet engine is unavailable
        c_file = os.path.join(OPTIONS_CACHE_DIR, f"{symbol}.csv")
        df_combined.to_csv(c_file)
        if symbol.startswith("BANKNIFTY"):
            os.makedirs(BN_LEGACY_CACHE_DIR, exist_ok=True)
            df_combined.to_csv(os.path.join(BN_LEGACY_CACHE_DIR, f"{symbol}.csv"))
    except Exception as e:
        print(f"[WARN] Failed to write option cache for {symbol}: {e}")

def fetch_real_option_candles(api: SmartConnect, contract: dict, from_date: datetime.datetime, to_date: datetime.datetime, force_api: bool = False) -> pd.DataFrame:
    """
    Fetches real 1-minute OHLCV candles for the option contract.
    First checks disk cache (data/real_options_cache).
    If cache misses, is stale, or API is required, fetches from Angel One SmartAPI and updates cache.
    """
    if not contract:
        return pd.DataFrame()

    sym = contract.get("symbol", "")
    if isinstance(from_date, str):
        from_date = pd.to_datetime(from_date)
    if isinstance(to_date, str):
        to_date = pd.to_datetime(to_date)

    if hasattr(from_date, "tzinfo") and from_date.tzinfo is not None:
        from_date = from_date.replace(tzinfo=None)
    if hasattr(to_date, "tzinfo") and to_date.tzinfo is not None:
        to_date = to_date.replace(tzinfo=None)

    now_ist = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5, minutes=30)
    now_ist = now_ist.replace(tzinfo=None)
    effective_to = min(to_date, now_ist)

    # 1. Check local disk cache first
    df_cached = load_cached_contract_candles(sym) if sym else pd.DataFrame()
    if not force_api and not df_cached.empty:
        sub = df_cached[(df_cached.index >= from_date) & (df_cached.index <= effective_to)]
        is_today = (effective_to.date() == now_ist.date())
        # For today, cache is fresh if it covers up to the target minute bar (capped at 15:29 market close)
        market_close_ts = datetime.datetime.combine(effective_to.date(), datetime.time(15, 29))
        target_bar_ts = min(effective_to, market_close_ts).replace(second=0, microsecond=0)
        cache_is_fresh = (df_cached.index.max() >= target_bar_ts)

        if len(sub) >= 5 and (cache_is_fresh or not is_today or api is None):
            return sub

    # If token is non-numeric (e.g. symbol name from offline indexing), cannot query SmartAPI
    if not str(contract.get("token", "")).isdigit():
        if not df_cached.empty:
            sub = df_cached[(df_cached.index >= from_date) & (df_cached.index <= effective_to)]
            if not sub.empty:
                return sub
        return pd.DataFrame()

    if not api:
        # Return whatever is in cache if API is offline
        if not df_cached.empty:
            return df_cached[(df_cached.index >= from_date) & (df_cached.index <= effective_to)]
        return pd.DataFrame()

    # 2. Fetch from Angel One SmartAPI
    import time as time_lib
    if not df_cached.empty and df_cached.index.max() >= from_date:
        fetch_from = max(from_date, df_cached.index.max() - datetime.timedelta(minutes=2))
    else:
        fetch_from = from_date

    from_str = fetch_from.strftime("%Y-%m-%d %H:%M")
    to_str = effective_to.strftime("%Y-%m-%d %H:%M")

    for attempt in range(4):
        try:
            time_lib.sleep(0.4)
            res = api.getCandleData({
                "exchange": contract.get("exch_seg", "NFO"),
                "symboltoken": str(contract["token"]),
                "interval": "ONE_MINUTE",
                "fromdate": from_str,
                "todate": to_str
            })

            if res and res.get("status") and res.get("data"):
                df_new = pd.DataFrame(res["data"], columns=["timestamp", "open", "high", "low", "close", "volume"])
                df_new["timestamp"] = pd.to_datetime(df_new["timestamp"]).dt.tz_localize(None)
                df_new.set_index("timestamp", inplace=True)
                df_new.sort_index(inplace=True)

                # Persist & merge to disk cache
                save_contract_candles_to_cache(sym, df_new)

                # Reload combined cache to return the complete continuous window
                df_full = load_cached_contract_candles(sym)
                if not df_full.empty:
                    return df_full[(df_full.index >= from_date) & (df_full.index <= effective_to)]
                return df_new[(df_new.index >= from_date) & (df_new.index <= effective_to)]
            elif res and "exceeding access rate" in str(res):
                time_lib.sleep(1.5 * (attempt + 1))
            else:
                break
        except Exception as e:
            if "exceeding access rate" in str(e):
                time_lib.sleep(1.5 * (attempt + 1))
            else:
                print(f"[WARN] Failed to fetch real candles for {contract.get('symbol')}: {e}")
                break

    # If API returned empty but we have cached data, return cached
    if not df_cached.empty:
        return df_cached[(df_cached.index >= from_date) & (df_cached.index <= effective_to)]

    return pd.DataFrame()

def get_candle_feed(api, target_date, strike, opt_type, underlying, day_df):
    """
    Returns (df_opt, symbol, feed_label).
    Attempts to fetch real option candles from Angel One or cache;
    falls back cleanly to Black-Scholes pricing if outside cache range.
    """
    contract = get_active_option_contract(target_date, strike, opt_type, underlying=underlying)
    if contract:
        t_min = day_df["timestamp"].min()
        t_max = day_df["timestamp"].max()
        df_opt = fetch_real_option_candles(api, contract, t_min, t_max)
        if not df_opt.empty and len(df_opt) >= 5:
            return df_opt, contract["symbol"], "Real Option Tick"

    from src.features.greeks import black_scholes_price
    # Determine exact DTE from real contract expiry or official scrip master
    if contract and contract.get("expiry_date"):
        days_ahead = max(0, (contract["expiry_date"] - target_date).days)
    else:
        exp_date = get_nearest_expiry_date(target_date, underlying)
        days_ahead = max(0, (exp_date - target_date).days)
    dte = max(0.001, float(days_ahead) / 365.25)
    sigma = 0.18 if underlying.upper() == "BANKNIFTY" else 0.15
    df_synth = pd.DataFrame(index=day_df["timestamp"])
    prices = [black_scholes_price(float(s), float(strike), dte, 0.07, sigma, opt_type.upper()) for s in day_df["close"]]
    df_synth["open"] = prices
    df_synth["high"] = prices
    df_synth["low"] = prices
    df_synth["close"] = prices
    sym = f"{underlying}_{target_date.strftime('%d%b%y').upper()}_{strike}_{opt_type}"
    return df_synth, sym, "BSM Fallback"


def get_banknifty_monthly_expiry(target_date: datetime.date) -> datetime.date:
    """Computes the last Tuesday of the month for BankNifty monthly contracts."""
    last_day = calendar.monthrange(target_date.year, target_date.month)[1]
    d = datetime.date(target_date.year, target_date.month, last_day)
    offset = (d.weekday() - 1) % 7
    exp_this_month = adjusted_expiry(d - datetime.timedelta(days=offset))
    if target_date <= exp_this_month:
        return exp_this_month
    if target_date.month == 12:
        next_year, next_month = target_date.year + 1, 1
    else:
        next_year, next_month = target_date.year, target_date.month + 1
    last_day_next = calendar.monthrange(next_year, next_month)[1]
    d_next = datetime.date(next_year, next_month, last_day_next)
    offset_next = (d_next.weekday() - 1) % 7
    return adjusted_expiry(d_next - datetime.timedelta(days=offset_next))


def get_nearest_expiry_date(target_date: datetime.date, underlying: str = "NIFTY") -> datetime.date:
    """Finds the nearest valid expiry date on or after target_date from the contract database or calendar rules."""
    underlying_u = underlying.upper()
    _init_lookup_cache(underlying_u)
    exp_list = _EXP_MAP_CACHE.get(underlying_u, [])
    # Only trust cached active contract if within 35 days (avoids matching far future 2026/2027 contract on 2025 dates)
    valid = [e for e in exp_list if e[1] >= target_date and (e[1] - target_date).days <= 35]
    if valid:
        return valid[0][1]
    if underlying_u == "BANKNIFTY":
        return get_banknifty_monthly_expiry(target_date)
    else:
        return weekly_expiry(target_date)

def select_dynamic_affordable_strike(
    api: SmartConnect,
    target_date: datetime.date,
    spot: float,
    opt_type: str,
    underlying: str,
    day_df: pd.DataFrame,
    entry_ts: pd.Timestamp = None,
    max_budget: float = None,
    min_premium: float = None
) -> tuple:
    """
    Selects the optimal strike matching breakout direction within max_budget.
    If the preferred ATM / OTM strike exceeds max_budget, dynamically scans
    progressively further OTM strikes until an affordable strike is found.
    
    Returns:
        (strike, df_opt, symbol, feed_label, entry_p, cost)
    """
    if max_budget is None:
        max_budget = config.MAX_CAPITAL_PER_TRADE
    if min_premium is None:
        min_premium = config.DYNAMIC_MIN_PREMIUM

    underlying = underlying.upper()
    lot_size = config.BANKNIFTY_LOT_SIZE if underlying == "BANKNIFTY" else config.LOT_SIZE
    step = config.BANKNIFTY_STRIKE_STEP if underlying == "BANKNIFTY" else config.STRIKE_STEP
    init_offset = config.S1_OTM_OFFSET if underlying == "BANKNIFTY" else 0
    max_offset = 7000 if underlying == "BANKNIFTY" else 600
    atm = int(round(spot / float(step)) * step)

    offsets = list(range(init_offset, max_offset + step, step))

    for off in offsets:
        k = (atm + off) if opt_type.upper() == "CE" else (atm - off)
        df_opt, sym, feed = get_candle_feed(api, target_date, k, opt_type, underlying, day_df)
        if not df_opt.empty:
            sub = df_opt[df_opt.index >= entry_ts] if entry_ts is not None else df_opt
            if not sub.empty:
                p = round(float(sub.iloc[0]["close"]) * (1.0 + config.SLIPPAGE_PCT), 2)
                cost = round(p * lot_size, 2)
                candidate = (k, df_opt, sym, feed, p, cost)
                if cost <= max_budget and p >= min_premium:
                    return candidate

    return atm, pd.DataFrame(), "", "", 0.0, 0.0


def get_option_contract_by_rank(
    target_date: datetime.date,
    strike: int,
    opt_type: str,
    underlying: str = "NIFTY",
    expiry_rank: int = 1,
) -> Optional[dict]:
    """
    Returns option contract for expiry_rank=1 (nearest active expiry >= target_date)
    or expiry_rank=2 (next-week active expiry), or None if unavailable.
    """
    underlying_u = underlying.upper()
    _init_lookup_cache(underlying_u)
    exp_list = _EXP_MAP_CACHE.get(underlying_u, [])
    if not exp_list:
        return None
    valid = [e for e in exp_list if 0 <= (e[1] - target_date).days <= 35]
    idx = max(0, int(expiry_rank) - 1)
    if len(valid) <= idx:
        return None
    exp_str = valid[idx][0]
    lookup = _LOOKUP_CACHE.get(underlying_u, {})
    return lookup.get((exp_str, opt_type.upper(), int(strike)))


def is_liquid_real_bar(row, min_volume: int = None, min_oi: int = 10000, allow_zero_oi: bool = True) -> bool:
    """
    Strict real-option liquidity gate matching research_engine:
    valid positive OHLC, volume >= LOT_SIZE (65), and OI >= 10,000 when reported
    (or OI == 0 with tight spread only when allow_zero_oi=True for live SmartAPI historical bars).
    """
    if min_volume is None:
        min_volume = config.LOT_SIZE
    try:
        o = float(row["open"])
        h = float(row["high"])
        l = float(row["low"])
        c = float(row["close"])
        v = float(row["volume"])
        oi_raw = row["oi"] if "oi" in row else 0.0
        oi = 0.0 if pd.isna(oi_raw) else float(oi_raw)
    except Exception:
        return False
    if any(not np.isfinite(x) for x in (o, h, l, c, v, oi)) or o <= 0.0 or l <= 0.0 or h < l or c <= 0.0:
        return False
    if v < float(min_volume):
        return False
    if oi == 0.0:
        if not allow_zero_oi:
            return False
        if (h - l) > 0.25 * max(1.0, c):
            return False
    elif oi < float(min_oi):
        return False
    return True


def compute_option_vwap_at(df_opt: pd.DataFrame, sig_ts: pd.Timestamp) -> float:
    """Computes causal session VWAP (sum(vol * HLC3) / sum(vol)) through sig_ts."""
    if df_opt is None or df_opt.empty:
        return float("nan")
    df = df_opt.copy()
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"]).dt.tz_localize(None)
        df = df.set_index("timestamp", drop=False)
    else:
        df.index = pd.to_datetime(df.index).tz_localize(None)
    day_df = df[(df.index.date == sig_ts.date()) & (df.index <= sig_ts)].sort_index()
    if day_df.empty:
        return float("nan")
    vol = pd.to_numeric(day_df["volume"], errors="coerce").fillna(0.0).clip(lower=0.0)
    hlc3 = (
        pd.to_numeric(day_df["high"], errors="coerce")
        + pd.to_numeric(day_df["low"], errors="coerce")
        + pd.to_numeric(day_df["close"], errors="coerce")
    ) / 3.0
    valid = (vol > 0.0) & hlc3.notna()
    c_vol = float(vol[valid].sum())
    if c_vol <= 0.0:
        return float("nan")
    return float((vol[valid] * hlc3[valid]).sum() / c_vol)


def get_real_only_candle_feed(
    api: SmartConnect,
    target_date: datetime.date,
    strike: int,
    opt_type: str,
    underlying: str = "NIFTY",
    from_ts: datetime.datetime = None,
    to_ts: datetime.datetime = None,
    expiry_rank: int = 1,
    contract: Optional[dict] = None,
    allow_cache_only: bool = False,
):
    """
    Strictly real option candles from disk cache or Angel One SmartAPI.
    NEVER invokes Black-Scholes or synthetic fallback pricing.
    Returns (df_opt, symbol, feed_label, contract).
    """
    if contract is None:
        contract = get_option_contract_by_rank(target_date, strike, opt_type, underlying=underlying, expiry_rank=expiry_rank)
    if not contract:
        return pd.DataFrame(), "", "NO_REAL_CONTRACT", None

    if from_ts is None:
        from_ts = datetime.datetime.combine(target_date, datetime.time(9, 15))
    if to_ts is None:
        to_ts = datetime.datetime.combine(target_date, datetime.time(15, 29))

    if allow_cache_only and api is None:
        df_opt = load_cached_contract_candles(contract.get("symbol", ""))
        if not df_opt.empty:
            df_opt = df_opt[(df_opt.index >= from_ts) & (df_opt.index <= to_ts)]
    else:
        df_opt = fetch_real_option_candles(api, contract, from_ts, to_ts)

    if df_opt is None or df_opt.empty:
        return pd.DataFrame(), contract.get("symbol", ""), "NO_REAL_CANDLES", contract
    return df_opt, contract.get("symbol", ""), "Real Option Tick", contract


def select_real_portfolio_strike(
    api: SmartConnect,
    target_date: datetime.date,
    spot_sig: float,
    sig_ts: pd.Timestamp,
    opt_type: str,
    expiry_rank: int = 1,
    min_prem: float = 80.0,
    max_budget: float = 9500.0,
    target_prem: Optional[float] = None,
    require_opt_vwap: bool = False,
    underlying: str = "NIFTY",
    candles_override: Optional[Dict[Tuple[int, str], pd.DataFrame]] = None,
    require_live_contract: bool = False,
) -> Optional[dict]:
    """
    Selects a real liquid NIFTY option contract matching portfolio sizing criteria:
    - target_prem is None (P1 high-delta mode): highest liquid close in [min_prem, max_budget/LOT_SIZE]
    - target_prem is set (P2/P3/P4 mode): liquid strike closest to target_prem inside [min_prem, max_budget/LOT_SIZE]
    Strictly ZERO BSM/synthetic fallbacks.
    """
    lot_size = config.LOT_SIZE
    step = config.STRIKE_STEP
    max_prem = float(max_budget) / float(lot_size)
    atm = int(round(float(spot_sig) / float(step)) * step)
    opt_u = opt_type.upper()
    sign = 1 if opt_u == "CE" else -1

    if target_prem is None:
        if candles_override is not None:
            strikes_to_scan = sorted(int(k) for (k, ot) in candles_override.keys() if ot == opt_u)
        else:
            strikes_to_scan = [atm + sign * i * step for i in range(-6, 16)]
    else:
        strikes_to_scan = [atm + sign * i * step for i in range(-2, 11)]

    allow_zero_oi = (api is not None) and (candles_override is None)

    t_start = datetime.datetime.combine(target_date, datetime.time(9, 15))
    sig_ts = pd.Timestamp(sig_ts).tz_localize(None)
    t_end = sig_ts.to_pydatetime()

    best = None
    best_score = None
    from src.data.session_feed import CandleFeed
    chain = None
    if require_live_contract and isinstance(api, CandleFeed):
        # Use the same Final E VWAP debit ceiling before requesting strike
        # history. Swing signals still need their original full price window.
        ceiling = .965*max_budget if require_opt_vwap and getattr(api,"book","")=="E" else max_budget
        chain = api.chain(target_date,strikes_to_scan,opt_u,expiry_rank,t_start,t_end,
                          target=target_prem,floor=min_prem,budget=ceiling)
        if not chain:
            return None
    for k in strikes_to_scan:
        if chain is not None:
            if k not in chain:
                continue
            df_opt, sym, feed_lbl, contract = chain[k]
        elif candles_override is not None:
            df_opt = candles_override.get((int(k), opt_u), pd.DataFrame())
            contract = get_option_contract_by_rank(target_date, int(k), opt_u, underlying=underlying, expiry_rank=expiry_rank)
            sym = contract["symbol"] if contract else f"{underlying}_{k}_{opt_u}"
            feed_lbl = "Real Option Tick"
        else:
            df_opt, sym, feed_lbl, contract = get_real_only_candle_feed(
                api, target_date, int(k), opt_u, underlying=underlying,
                from_ts=t_start, to_ts=t_end + datetime.timedelta(minutes=5), expiry_rank=expiry_rank
            )
        if df_opt is None or df_opt.empty:
            continue
        df_idx = df_opt.copy()
        if "timestamp" in df_idx.columns and df_idx.index.name != "timestamp":
            df_idx["timestamp"] = pd.to_datetime(df_idx["timestamp"]).dt.tz_localize(None)
            df_idx = df_idx.set_index("timestamp", drop=False)
        else:
            df_idx.index = pd.to_datetime(df_idx.index).tz_localize(None)

        if sig_ts not in df_idx.index:
            continue
        row = df_idx.loc[sig_ts]
        if isinstance(row, pd.DataFrame):
            row = row.iloc[-1]
        if require_live_contract:
            if not contract or not str(contract.get("token", "")).isdigit():
                continue
            lot_size = int(contract.get("lotsize") or 0)
            if lot_size <= 0:
                continue
            max_prem = float(max_budget) / lot_size
        shadow = getattr(api,"book","A") in ("B","E")
        if chain is not None and "oi" not in row and api.depth is not None:
            # Use only pre-boundary OI. Original retains the narrow-bar fallback
            # for absent OI, while Pause requires positive evidence.
            from src.data.paper_depth import MarketDepth
            if shadow or isinstance(api.depth,MarketDepth):
                row = row.copy()
                row["oi"] = api.depth.signal_oi(contract["token"], t_end)
        if shadow:
            if chain is not None and pd.isna(row.get("oi")):
                api.scan["oi_missing"] = api.scan.get("oi_missing",0)+1
            if pd.isna(row.get("oi")) or row.get("oi",0) < 10000:
                if chain is not None:
                    api.scan["oi_rejected"] = api.scan.get("oi_rejected",0)+1
                continue
        if not is_liquid_real_bar(row, min_volume=max(65,lot_size) if shadow else lot_size, allow_zero_oi=allow_zero_oi):
            continue
        if chain is not None:
            api.scan["liquid"] += 1
        close_p = float(row["close"])
        if not (min_prem <= close_p <= max_prem):
            continue

        cand = {
            "strike": int(k),
            "opt_type": opt_u,
            "symbol": sym,
            "contract": contract,
            "df_opt": df_idx,
            "feed": feed_lbl,
            "sig_close": close_p,
            "signal_volume": int(row["volume"]),
            "signal_oi": None if pd.isna(row.get("oi")) else int(row["oi"]),
        }
        if shadow and require_opt_vwap:
            debit = close_p * lot_size
            if debit > .965 * max_budget or not close_p > compute_option_vwap_at(df_idx,sig_ts):
                continue
            window = df_idx.loc[(df_idx.index > sig_ts-pd.Timedelta(minutes=10)) & (df_idx.index <= sig_ts)]
            score = (window["volume"].sum() if target_prem is None else -abs(debit-.95*max_budget))
            if best_score is None or score > best_score:
                best_score, best = score, cand
        elif target_prem is None:
            score = close_p  # Highest premium (highest delta <= max_budget)
            if best_score is None or score > best_score:
                best_score = score
                best = cand
        else:
            score = abs(close_p - float(target_prem))
            if best_score is None or score < best_score:
                best_score = score
                best = cand

    if chain is not None and best is None:
        n = api.scan["received"]
        liquid = api.scan["liquid"]
        api.scan["reason"] = (f"{opt_u} · {n}/{len(chain)} signal bars, {liquid} liquid; "
                              f"none eligible at ₹{min_prem:g}+ within ₹{max_budget:g}")
    if best is not None and require_opt_vwap:
        ov = compute_option_vwap_at(best["df_opt"], sig_ts)
        if not np.isfinite(ov) or best["sig_close"] <= ov:
            if chain is not None:
                api.scan["reason"] = (f"{best['strike']} {opt_u} · option VWAP unavailable" if not np.isfinite(ov)
                                      else f"{best['strike']} {opt_u} · close ₹{best['sig_close']:.2f} ≤ VWAP ₹{ov:.2f}")
            return None

    if chain is not None and best is not None:
        api.scan.update(reason="Candidate selected, fill unverified", selected=best["symbol"], signal_close=best["sig_close"],
                        volume_units=best["signal_volume"], signal_oi=best["signal_oi"])
    return best
