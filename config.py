"""
Configuration module for Nifty & BankNifty Options + Nifty Futures Portfolio Engine.
Architecture:
Options Core (INR 38,000 pool, 2 active slots <= INR 9,500/trade):
1. Strategy 1: BankNIFTY 15M Directional Breakout (Trend Aligned 100-pt OTM, SL -25%, TP +80%)
2. Strategy 2: Nifty 1M Pullback Option Scalper (Paper Only - Target +10%, SL -11.5%, 1-Loss Kill Switch)

Futures Core (Dedicated INR 3,50,000 pool, Overnight ON):
F1. Futures F1: Nifty 15M SMA 10/30 Trend (2.0x ATR SL, RSI 50/50, Opposite-Cross Reversal)
"""
from dataclasses import dataclass, field
from typing import List

@dataclass
class TradingConfig:
    # Asset settings
    INDEX_NAME: str = "NIFTY"
    LOT_SIZE: int = 65  # Official NSE Nifty standard lot size
    BANKNIFTY_LOT_SIZE: int = 30  # Official NSE BankNifty standard lot size
    STRIKE_STEP: int = 50  # Nifty strike intervals
    BANKNIFTY_STRIKE_STEP: int = 100  # BankNifty strike intervals

    # Capital and risk controls (Options Core)
    INITIAL_CAPITAL: float = 100000.0  # Final E options portfolio starting capital (shared historical baseline)
    MAX_CAPITAL_PER_TRADE: float = 9500.0  # Safe cap per option trade to preserve buffer
    MAX_CONCURRENT_POSITIONS: int = 2  # Maximum concurrent active option positions (S1, S2)
    DYNAMIC_STRIKE_ENABLED: bool = True  # Dynamically pick cheaper OTM strike if premium exceeds budget
    DYNAMIC_MIN_PREMIUM: float = 25.0  # Ensure candidate strike has sufficient delta & liquidity

    # Execution & Charges (Indian Stock Market)
    BROKERAGE_PER_ORDER: float = 20.0  # Angel One flat brokerage (INR 20 per order)
    STT_PCT_ON_SELL: float = 0.0015  # STT 0.15% on option sell turnover
    EXCHANGE_TURNOVER_PCT: float = 0.000355299  # 0.0355299% NSE exchange charge
    GST_PCT: float = 0.18  # 18% GST on (Brokerage + Exchange turnover)
    SEBI_CHARGES_PCT: float = 0.000001  # INR 10 per crore
    STAMP_DUTY_PCT_BUY: float = 0.00003  # 0.003% on buy value
    SLIPPAGE_PCT: float = 0.005  # 0.5% realistic execution slippage

    # Greeks & Market Parameters
    RISK_FREE_RATE: float = 0.07  # RBI repo / risk-free rate ~7%
    DEFAULT_IV: float = 0.15  # Benchmark IV 15%

    # Timing (IST)
    MARKET_START_TIME: str = "09:15"
    TRADE_START_TIME: str = "09:30"
    SQUARE_OFF_TIME: str = "15:15"

    # =========================================================================
    # CORE STRATEGY PARAMETERS
    # =========================================================================

    # STRATEGY 1: BANKNIFTY 15M DIRECTIONAL BREAKOUT (FORMERLY STRATEGY 2)
    S1_ENABLED: bool = True
    S1_BOX_START: str = "09:15"
    S1_BOX_END: str = "09:30"
    S1_BUFFER_PTS: float = 40.0  # 40.0 pt breakout buffer
    S1_MAX_BOX_PCT: float = 1.20  # Filter out boxes wider than 1.20%
    S1_USE_EMA_TREND: bool = True  # Confirm Spot > 20-EMA for CE, Spot < 20-EMA for PE
    S1_OTM_OFFSET: int = 100  # 100-pt OTM option
    S1_SL_PCT: float = 0.25  # -25% stop loss
    S1_TARGET_PCT: float = 0.80  # +80% profit target
    S1_TRAIL_TRIGGER_PCT: float = 0.50  # Profit trigger (+50%) to lock return floor
    S1_TRAIL_FLOOR_PCT: float = 0.10  # Guaranteed return floor (+10%) once trigger reached
    S1_ENTRY_CUTOFF: str = "13:00"  # Avoid low-conviction afternoon chop
    S1_MAX_BUDGET: float = 9500.0

    # STRATEGY 2: NIFTY 1M PULLBACK OPTION SCALPER (PAPER TRADE ONLY; FORMERLY STRATEGY 3)
    S2_ENABLED: bool = True
    S2_PAPER_ONLY: bool = True
    S2_FAST_EMA: int = 9
    S2_SLOW_EMA: int = 21
    S2_TREND_EMA: int = 50
    S2_TARGET_PCT: float = 0.10  # +10% target on ATM option premium
    S2_SL_PCT: float = 0.115     # -11.5% stop loss on ATM option premium
    S2_MAX_WINS: int = 4         # Max 4 wins per day
    S2_MAX_LOSSES: int = 1       # Single-loss kill switch: 1 loss terminates trading for the day
    S2_START_TIME: str = "09:20" # Avoid opening 09:15 wicks
    S2_ENTRY_CUTOFF: str = "14:30" # Avoid late-day decay
    S2_COOLDOWN_MINS: int = 10   # 10-minute cooldown between trades
    S2_SKIP_TUESDAY: bool = False # False = All days active, True = Skip Tuesday expiry
    S2_MAX_BUDGET: float = 9500.0

    # =========================================================================
    # FUTURES TREND ENGINE (DEDICATED CAPITAL POOL & OVERNIGHT PERSISTENCE)
    # =========================================================================
    F1_BE_TRIGGER_R: float = 2.0
    F1_LOCK_TRIGGER: float = 165.0
    F1_LOCK_POINTS: float = 50.0
    F1_TRAIL_TRIGGER: float = 350.0
    F1_TRAIL_SHARE: float = 0.60
    F1_SPOT_OFFSET: float = 1.0
    F1_EQUITY_PER_LOT: float = 350000.0
    F1_BE_OFFSET_PTS: float = 15.0             # Lock SL to Entry +/- 15.0 pts once BE is armed
    F1_ENABLED: bool = True
    F1_PAPER_ONLY: bool = True
    F1_STRATEGY_NAME: str = "Futures F1: Nifty 15M SMA 10/30 Trend"
    FUTURES_INITIAL_CAPITAL: float = 350000.0  # Recommended 1-lot pool (margin + drawdown cushion)
    FUTURES_MARGIN_PER_LOT: float = 165000.0   # Approximate NSE span + exposure margin per lot
    FUTURES_LOTS: int = 1
    FUTURES_SLIPPAGE_PTS: float = 1.0          # 1.0 index point slippage per side
    F1_TIMEFRAME_MINS: int = 15
    F1_FAST_SMA: int = 10
    F1_SLOW_SMA: int = 30
    F1_ATR_LEN: int = 14
    F1_ATR_SL_MULT: float = 2.0                # SL = signal close +/- 2.0 * ATR(14)
    F1_RSI_LEN: int = 14
    F1_RSI_BULL: float = 50.0                  # Long filter: RSI > 50
    F1_RSI_BEAR: float = 60.0                  # Short filter: RSI < 40
    F1_OVERNIGHT: bool = True                  # Hold multi-day overnight swings
    F1_EXIT_MODE: str = "reversal"             # Exit on SL hit or opposite SMA 10/30 crossover
    F1_ROLLOVER_TIME: str = "15:00"            # Expiry-day rollover window (while CI loop active)

    # Risk Controls
    MAX_DAILY_LOSS: float = 2500.0  # Max option account daily loss limit
    MAX_TRADES_PER_DAY: int = 4  # Max trades across option portfolio per day

    # =========================================================================
    # VALIDATED 4-PILLAR NIFTY OPTIONS PORTFOLIO (P1-P4, INR 38,000 SHARED POOL)
    # =========================================================================
    PORTFOLIO_ENABLED: bool = True
    TRADING_MODE: str = "PAPER"
    ALLOW_REAL_ORDERS: bool = False
    PAPER_LATENCY_MS: int = 200
    PAPER_QUOTE_MAX_SECONDS: float = 2.0
    PAPER_TIMEOUT_SECONDS: float = 4.0
    PAPER_MAX_ENTRY_SECONDS: int = 60
    PORTFOLIO_MAX_SLOTS: int = 4
    LEGACY_OPTIONS_ENABLED_IN_ALL: bool = False  # Run P1-P4 (+ F1) in --strategy all by default
    PORTFOLIO_ALLOW_SYNTHETIC_FALLBACK: bool = False  # Strictly 0 BSM / synthetic fallbacks

    # Pillar 1: 15M Afternoon SuperTrend(14, 2.0) + Spot VWAP + Opt VWAP (Nearest Expiry, Intraday)
    P1_ENABLED: bool = True
    P1_STRATEGY_NAME: str = "Portfolio P1: Nifty 15M Afternoon SuperTrend+VWAP"
    P1_START_MIN: int = 180   # 12:15 IST (m=180)
    P1_END_MIN: int = 315     # 14:30 IST (m=315)
    P1_MIN_DAY_RANGE_PCT: float = 0.004
    P1_MIN_PREMIUM: float = 80.0
    P1_MAX_BUDGET: float = 9500.0
    P1_SL_PCT: float = 0.24
    P1_TARGET_PCT: float = 0.65
    P1_MAX_HOLD_MINS: int = 180

    # Pillar 2: Disjoint EOD EMA20 + Open-Aligned 1-Day Next-Week Swing (Only when P3 inactive)
    P2_ENABLED: bool = True
    P2_STRATEGY_NAME: str = "Portfolio P2: Nifty Disjoint EOD EMA20 Swing"
    P2_SIGNAL_MIN: int = 344  # 14:59 completed bar close -> 15:00 entry
    P2_TARGET_PREMIUM: float = 80.0
    P2_MAX_BUDGET: float = 6000.0
    P2_SL_PCT: float = 0.24
    P2_TARGET_PCT: float = 0.60
    P2_TRAIL_TRIGGER_PCT: float = 0.32
    P2_TRAIL_FLOOR_PCT: float = 0.16
    P2_TRAIL_GIVEBACK_PCT: float = 0.20
    P2_MAX_HOLD_DAYS: int = 1

    # Pillar 3: Daily IBS (>0.75 / <0.25) 3-Day Next-Week Overnight Swing
    P3_ENABLED: bool = True
    P3_STRATEGY_NAME: str = "Portfolio P3: Nifty Daily IBS Swing"
    P3_SIGNAL_MIN: int = 344  # 14:59 completed bar close -> 15:00 entry
    P3_MIN_DAY_RANGE_PCT: float = 0.003
    P3_IBS_HIGH: float = 0.75
    P3_IBS_LOW: float = 0.25
    P3_TARGET_PREMIUM: float = 80.0
    P3_MAX_BUDGET: float = 6000.0
    P3_SL_PCT: float = 0.24
    P3_TARGET_PCT: float = 0.75
    P3_TRAIL_TRIGGER_PCT: float = 0.35
    P3_TRAIL_FLOOR_PCT: float = 0.20
    P3_TRAIL_GIVEBACK_PCT: float = 0.22
    P3_MAX_HOLD_DAYS: int = 3

    # Pillar 4: 10M Morning Trend Pullback-Reclaim (Next-Week Expiry, Intraday)
    P4_ENABLED: bool = True
    P4_STRATEGY_NAME: str = "Portfolio P4: Nifty 10M Morning Pullback-Reclaim"
    P4_START_MIN: int = 45    # 10:00 IST (m=45)
    P4_END_MIN: int = 180     # 12:15 IST (m=180)
    P4_RSI_LONG_LO: float = 48.0
    P4_RSI_LONG_HI: float = 68.0
    P4_RSI_SHORT_LO: float = 32.0
    P4_RSI_SHORT_HI: float = 52.0
    P4_TARGET_PREMIUM: float = 85.0
    P4_MIN_PREMIUM: float = 65.0
    P4_MAX_BUDGET: float = 6000.0
    P4_SL_PCT: float = 0.22
    P4_TARGET_PCT: float = 0.65
    P4_MAX_HOLD_MINS: int = 210

    ACTIVE_STRATEGIES: List[str] = field(default_factory=lambda: [
        "Portfolio P1: Nifty 15M Afternoon SuperTrend+VWAP",
        "Portfolio P2: Nifty Disjoint EOD EMA20 Swing",
        "Portfolio P3: Nifty Daily IBS Swing",
        "Portfolio P4: Nifty 10M Morning Pullback-Reclaim",
    ])
    LEGACY_STRATEGIES: List[str] = field(default_factory=lambda: [
        "Strategy 1: BankNIFTY 15M Directional Breakout",
        "Strategy 2: Nifty 1M Pullback Scalper",
    ])
    FUTURES_STRATEGIES: List[str] = field(default_factory=lambda: [
        "Futures F1: Nifty 15M SMA 10/30 Trend",
    ])

config = TradingConfig()


def option_charges(buy_value, sell_value, trade_date, legs=1):
    """Estimated round-trip charges for purchased options, in rupees."""
    date_key = str(trade_date)[:10]
    stt_rate = config.STT_PCT_ON_SELL if date_key >= "2026-04-01" else 0.001
    if date_key < "2024-10-01":
        stt_rate = 0.000625
    turnover = buy_value + sell_value
    brokerage = 2 * legs * config.BROKERAGE_PER_ORDER
    exchange_rate = config.EXCHANGE_TURNOVER_PCT if date_key >= "2026-03-01" else 0.0003503
    ipft_rate = 0.000000001 if date_key >= "2026-03-01" else 0.000005
    exchange = turnover * (exchange_rate + ipft_rate)
    sebi = turnover * config.SEBI_CHARGES_PCT
    gst = (brokerage + exchange + sebi) * config.GST_PCT
    return round(brokerage + exchange + sebi + gst + sell_value * stt_rate
                 + buy_value * config.STAMP_DUTY_PCT_BUY, 2)


def futures_charges(buy_value, sell_value, trade_date, lots=1):
    """Estimated round-trip NSE F&O statutory charges & brokerage for NIFTY Futures, in rupees."""
    date_key = str(trade_date)[:10]
    if date_key >= "2026-04-01":
        stt_rate = 0.0005
    elif date_key >= "2024-10-01":
        stt_rate = 0.0002
    elif date_key >= "2023-04-01":
        stt_rate = 0.000125
    else:
        stt_rate = 0.0001
    turnover = float(buy_value) + float(sell_value)
    brokerage = 2 * lots * config.BROKERAGE_PER_ORDER
    exchange = turnover * 0.000019
    sebi = turnover * config.SEBI_CHARGES_PCT
    gst = (brokerage + exchange + sebi) * config.GST_PCT
    stt = float(sell_value) * stt_rate
    stamp = float(buy_value) * 0.00002
    return round(brokerage + exchange + sebi + gst + stt + stamp, 2)
