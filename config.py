# =============================================================================
# config.py — Trading bot configuration
# =============================================================================

import datetime as _dt
import os
import pathlib

# ---------------------------------------------------------------------------
# Load .env file from project directory (if present)
# Format: KEY=value  (one per line, # for comments, no quotes needed)
# ---------------------------------------------------------------------------
_env_path = pathlib.Path(__file__).parent / ".env"
if _env_path.exists():
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _v = _line.split("=", 1)
                os.environ.setdefault(_k.strip(), _v.strip())

# --- Alpaca Paper Trading ---
# Put your keys in the .env file — you only need to do this once.
ALPACA_API_KEY    = os.environ.get("ALPACA_API_KEY", "")
ALPACA_SECRET_KEY = os.environ.get("ALPACA_SECRET_KEY", "")
ALPACA_BASE_URL   = "https://paper-api.alpaca.markets"

if not ALPACA_API_KEY or not ALPACA_SECRET_KEY:
    import warnings
    warnings.warn(
        "ALPACA_API_KEY / ALPACA_SECRET_KEY not set — order placement will fail. "
        "Add them to the .env file in this folder.",
        stacklevel=2,
    )

# --- Account & Risk ---
ACCOUNT_SIZE    = 63.00          # USD
MAX_RISK_PCT    = 0.02           # 2% per trade
MAX_RISK_USD    = round(ACCOUNT_SIZE * MAX_RISK_PCT, 2)  # $1.26
MIN_RR          = 2.0            # minimum reward:risk ratio

# --- Universe filters ---
MIN_PRICE       = 1.00
MAX_PRICE       = 5.00
MIN_AVG_VOLUME  = 500_000        # filter illiquid names
VALID_EXCHANGES = {              # NYSE and NASDAQ only — no OTC/pink sheets
    "NYSE", "NYQ", "NYA",
    "NASDAQ", "NMS", "NGM", "NCM",
}

# --- US market holidays (NYSE closed) ---
# Update annually. Scanner and screener both use this to skip closed days.
US_MARKET_HOLIDAYS: frozenset = frozenset({
    # 2025
    _dt.date(2025, 1,  1),   # New Year's Day
    _dt.date(2025, 1, 20),   # MLK Day
    _dt.date(2025, 2, 17),   # Presidents' Day
    _dt.date(2025, 4, 18),   # Good Friday
    _dt.date(2025, 5, 26),   # Memorial Day
    _dt.date(2025, 6, 19),   # Juneteenth
    _dt.date(2025, 7,  4),   # Independence Day
    _dt.date(2025, 9,  1),   # Labor Day
    _dt.date(2025, 11, 27),  # Thanksgiving
    _dt.date(2025, 12, 25),  # Christmas
    # 2026
    _dt.date(2026, 1,  1),   # New Year's Day
    _dt.date(2026, 1, 19),   # MLK Day
    _dt.date(2026, 2, 16),   # Presidents' Day
    _dt.date(2026, 4,  3),   # Good Friday
    _dt.date(2026, 5, 25),   # Memorial Day
    _dt.date(2026, 6, 19),   # Juneteenth
    _dt.date(2026, 7,  3),   # Independence Day (observed)
    _dt.date(2026, 9,  7),   # Labor Day
    _dt.date(2026, 11, 26),  # Thanksgiving
    _dt.date(2026, 12, 25),  # Christmas
})

# --- Screener ---
# Update this list periodically — tickers get delisted, renamed, or leave the
# $1-$5 range. Confirmed-dead tickers waste API calls and slow the screener.
SEED_WATCHLIST = [
    "CMNV", "SNDL", "CLOV", "SOUN", "MMAT",   # CMNV = former NAKD; SOUN = SoundHound; MMAT replaces EXPR (bankrupt 2024)
    "KODK", "IDEX", "ZSAN", "NKLA", "FFIE",
    "MULN", "CIDM", "GFAI", "MDJH", "WKHS",   # GFAI = Guardforce AI; MDJH replaces ILUS
    "CRKN", "AMC",  "OPEN", "FNVT", "CTRM",    # FNVT replaces SPCE (bankrupt 2024); GOEV removed (bankrupt 2025)
]
TOP_N          = 5               # top tickers to trade each day
WATCHLIST_FILE = "watchlist.txt"

# --- Market hours (ET) ---
MARKET_OPEN_HOUR    = 9
MARKET_OPEN_MINUTE  = 30
MARKET_CLOSE_HOUR   = 16
SCAN_INTERVAL_MIN   = 5

# --- Signal parameters ---
RSI_LONG_MIN            = 50
RSI_LONG_MAX            = 75
RSI_SHORT_MIN           = 25
RSI_SHORT_MAX           = 50
VOLUME_SURGE            = 1.5    # current vol must be >= this × baseline
VWAP_PULLBACK_PCT       = 0.005  # 0.5% — how close price must touch VWAP
HIGHER_LOWER_CANDLES    = 3      # candles to check for higher-highs / lower-lows

# --- ATR stop parameters ---
ATR_PERIOD     = 14
ATR_MULTIPLIER = 1.5             # stop = entry ± ATR_MULTIPLIER × ATR

# --- SPY market filter ---
SPY_FILTER_LONG  = True          # suppress LONG  signals when SPY < its VWAP
SPY_FILTER_SHORT = False         # suppress SHORT signals when SPY > its VWAP

# --- Advanced risk management ---
MAX_CONCURRENT_POSITIONS = 2                                     # max open bracket positions
MAX_DAILY_LOSS_PCT       = 0.06                                  # stop trading after 6% loss
MAX_DAILY_LOSS_USD       = round(ACCOUNT_SIZE * MAX_DAILY_LOSS_PCT, 2)
