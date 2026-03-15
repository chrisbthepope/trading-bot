# =============================================================================
# scanner.py — Intraday rule-based signal engine
#
# Reads watchlist.txt, scans every 5 min during 9:30–4 PM ET.
# Data via yfinance (free). Orders via Alpaca paper trading API.
# Writes signals.json after every scan for the dashboard.
# Improvements: ATR stops, RVOL, SPY filter, daily loss limit,
#               max concurrent positions, open positions feed, trade journal,
#               sparklines, live config overrides, atomic JSON write.
# =============================================================================

import csv
import datetime
import json
import math
import os
import pathlib
import tempfile
import time
import zoneinfo

import pandas as pd
import requests
import yfinance as yf

import config

ET = zoneinfo.ZoneInfo("America/New_York")

# ---------------------------------------------------------------------------
# Paths (always relative to this file — safe regardless of cwd)
# ---------------------------------------------------------------------------

_HERE           = pathlib.Path(__file__).parent
_SIGNALS_FILE   = _HERE / "signals.json"
_JOURNAL_FILE   = _HERE / "trades.csv"
_CFG_OVERRIDE   = _HERE / "config_override.json"
_WL_FILE        = _HERE / config.WATCHLIST_FILE

# Session-level stats (accumulate across scan cycles)
_session = {"scans": 0, "total_signals": 0, "long_count": 0, "short_count": 0}
_session_symbols: set[str] = set()
_session_date:    datetime.date | None = None   # reset set when date changes

# Order dedup — prevents placing multiple orders for the same symbol in one session
_ordered_symbols: set[str] = set()
_order_date: datetime.date | None = None

# Daily loss tracking
_start_equity: float | None = None

# Last scan results — preserved in JSON even when market is closed
_last_signals:       list[dict] = []
_last_skipped:       list[dict] = []
_last_fmt_positions: list[dict] = []

# ---------------------------------------------------------------------------
# Alpaca API helpers
# ---------------------------------------------------------------------------

_ALPACA_HEADERS = {
    "APCA-API-KEY-ID":     config.ALPACA_API_KEY,
    "APCA-API-SECRET-KEY": config.ALPACA_SECRET_KEY,
    "Content-Type":        "application/json",
}
_ORDER_URL     = f"{config.ALPACA_BASE_URL}/v2/orders"
_ACCOUNT_URL   = f"{config.ALPACA_BASE_URL}/v2/account"
_POSITIONS_URL = f"{config.ALPACA_BASE_URL}/v2/positions"


def _get_account() -> dict | None:
    try:
        r = requests.get(_ACCOUNT_URL, headers=_ALPACA_HEADERS, timeout=5)
        r.raise_for_status()
        return r.json()
    except Exception:
        return None


def _get_positions() -> list[dict]:
    if not config.ALPACA_API_KEY:
        return []
    try:
        r = requests.get(_POSITIONS_URL, headers=_ALPACA_HEADERS, timeout=5)
        r.raise_for_status()
        data = r.json()
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _load_trades() -> dict[str, dict]:
    """Read trades.csv and return latest trade per symbol (keyed by symbol)."""
    trades: dict[str, dict] = {}
    if not _JOURNAL_FILE.exists():
        return trades
    try:
        with open(_JOURNAL_FILE, newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                sym = row.get("symbol", "").upper()
                if sym:
                    trades[sym] = row   # last row for each symbol wins
    except Exception:
        pass
    return trades


def _format_positions(raw: list[dict], trades: dict[str, dict] | None = None) -> list[dict]:
    """Enrich Alpaca positions with stop/target from trades.csv when available."""
    if trades is None:
        trades = {}
    out = []
    for p in raw:
        try:
            sym   = p["symbol"]
            trade = trades.get(sym, {})
            entry = {
                "symbol":          sym,
                "side":            p["side"],
                "qty":             int(float(p.get("qty", 0))),
                "avg_entry_price": round(float(p.get("avg_entry_price", 0)), 2),
                "current_price":   round(float(p.get("current_price", 0)), 2),
                "unrealized_pl":   round(float(p.get("unrealized_pl", 0)), 2),
                "unrealized_plpc": round(float(p.get("unrealized_plpc", 0)), 4),
            }
            if trade.get("stop"):
                entry["stop"]   = float(trade["stop"])
            if trade.get("target"):
                entry["target"] = float(trade["target"])
            out.append(entry)
        except Exception:
            pass
    return out


def _check_daily_loss() -> tuple[bool, float]:
    """Returns (limit_breached, loss_pct_as_positive_number)."""
    global _start_equity
    if _start_equity is None or not config.ALPACA_API_KEY:
        return False, 0.0
    account = _get_account()
    if not account:
        return False, 0.0
    try:
        equity   = float(account["equity"])
        loss_pct = (_start_equity - equity) / _start_equity
        return loss_pct >= config.MAX_DAILY_LOSS_PCT, round(loss_pct * 100, 2)
    except Exception:
        return False, 0.0


def _place_order(symbol: str, side: str, qty: int, stop: float, entry: float) -> bool:
    """Submit a market bracket order."""
    if qty <= 0:
        return False
    risk     = abs(entry - stop)
    tp_price = round(
        entry + config.MIN_RR * risk if side == "buy"
        else entry - config.MIN_RR * risk, 2
    )
    body = {
        "symbol":        symbol,
        "qty":           str(qty),
        "side":          side,
        "type":          "market",
        "time_in_force": "day",
        "order_class":   "bracket",
        "stop_loss":     {"stop_price": str(round(stop, 2))},
        "take_profit":   {"limit_price": str(tp_price)},
    }
    try:
        resp = requests.post(_ORDER_URL, json=body, headers=_ALPACA_HEADERS, timeout=5)
        resp.raise_for_status()
        print(f"  [order] {side.upper()} {qty} {symbol}  stop=${stop:.2f}  tp=${tp_price:.2f}  SUBMITTED")
        _log_trade(symbol, side, qty, entry, stop, tp_price, config.MIN_RR)
        return True
    except Exception as exc:
        print(f"  [order] Failed {side} {symbol}: {exc}")
        return False


# ---------------------------------------------------------------------------
# Trade journal
# ---------------------------------------------------------------------------

def _log_trade(symbol: str, side: str, shares: int, entry: float,
               stop: float, target: float, rr: float) -> None:
    """Append one row to trades.csv."""
    file_exists = _JOURNAL_FILE.exists()
    with open(_JOURNAL_FILE, "a", newline="") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(["datetime", "symbol", "side", "shares",
                             "entry", "stop", "target", "rr", "risk_usd"])
        now      = datetime.datetime.now(tz=ET).strftime("%Y-%m-%d %H:%M:%S")
        risk_usd = round(shares * abs(entry - stop), 2)
        writer.writerow([now, symbol, side, shares, entry, stop, target, rr, risk_usd])


# ---------------------------------------------------------------------------
# Config overrides (live-tunable without restarting the scanner)
# ---------------------------------------------------------------------------

def _load_cfg_overrides() -> dict:
    """Read config_override.json (if it exists) and return overrides dict."""
    if not _CFG_OVERRIDE.exists():
        return {}
    try:
        with open(_CFG_OVERRIDE) as f:
            return json.load(f)
    except Exception as exc:
        print(f"[scanner] WARNING: config_override.json parse error: {exc} — overrides disabled this cycle")
        return {}


# ---------------------------------------------------------------------------
# Bar fetching
# ---------------------------------------------------------------------------

def _fetch_bars(symbol: str, interval: str, period: str) -> pd.DataFrame | None:
    try:
        df = yf.download(symbol, period=period, interval=interval,
                         progress=False, auto_adjust=True)
        if df.empty:
            return None

        if isinstance(df.columns, pd.MultiIndex):
            df.columns = df.columns.get_level_values(0)
        df.columns = [c.lower() for c in df.columns]
        df.index   = pd.to_datetime(df.index)

        if df.index.tz is None:
            df.index = df.index.tz_localize("UTC").tz_convert(ET)
        else:
            df.index = df.index.tz_convert(ET)

        today = datetime.datetime.now(tz=ET).date()
        if interval == "1m":
            df = df[df.index.date == today]
        else:
            cutoff = datetime.datetime.now(tz=ET) - datetime.timedelta(days=5)
            df = df[df.index >= cutoff]

        return df if len(df) >= 5 else None
    except Exception as exc:
        print(f"  [fetch] {symbol} {interval}: {exc}")
        return None


# ---------------------------------------------------------------------------
# Indicators
# ---------------------------------------------------------------------------

def _vwap(df: pd.DataFrame) -> pd.Series:
    tp = (df["high"] + df["low"] + df["close"]) / 3
    return (tp * df["volume"]).cumsum() / df["volume"].cumsum()


def _rsi(closes: pd.Series, period: int = 14) -> float:
    delta    = closes.diff()
    gains    = delta.clip(lower=0)
    losses   = (-delta).clip(lower=0)
    avg_gain = gains.ewm(com=period - 1, min_periods=period).mean()
    avg_loss = losses.ewm(com=period - 1, min_periods=period).mean()
    rs = avg_gain / avg_loss
    return float((100 - 100 / (1 + rs)).iloc[-1])


def _ema(closes: pd.Series, span: int) -> float:
    return float(closes.ewm(span=span, adjust=False).mean().iloc[-1])


def _atr(df: pd.DataFrame, period: int | None = None) -> float:
    """Average True Range using Wilder EWM smoothing."""
    period     = period or config.ATR_PERIOD
    high       = df["high"]
    low        = df["low"]
    prev_close = df["close"].shift(1)
    tr = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low  - prev_close).abs(),
    ], axis=1).max(axis=1)
    return float(tr.ewm(com=period - 1, min_periods=period).mean().iloc[-1])


def _vol_ratio(df: pd.DataFrame, period: int = 20) -> float:
    """Current bar volume vs 20-bar rolling average."""
    avg = df["volume"].rolling(period).mean().iloc[-1]
    return float(df["volume"].iloc[-1] / avg) if avg and avg > 0 else 0.0


def _rvol(df5: pd.DataFrame) -> float:
    """Relative volume: current bar vs same-time-of-day average over past bars.
    Uses vectorized pandas ops — no iterrows."""
    today = datetime.datetime.now(tz=ET).date()
    today_bars = df5[df5.index.date == today]
    if today_bars.empty:
        return 0.0
    current_bar_time = today_bars.index[-1].time()
    current_vol      = float(today_bars["volume"].iloc[-1])
    # Boolean mask for historical bars at the same time-of-day
    hist_mask  = (df5.index.date != today) & (df5.index.time == current_bar_time)
    hist_bars  = df5[hist_mask]
    if hist_bars.empty:
        return 0.0
    if len(hist_bars) < 3:
        print(f"  [rvol] thin history ({len(hist_bars)} bar(s) at {current_bar_time}) — RVOL estimate may be unreliable")
    avg_hist_vol = float(hist_bars["volume"].mean())
    return round(current_vol / avg_hist_vol, 2) if avg_hist_vol > 0 else 0.0


def _higher_highs(df1: pd.DataFrame, n: int) -> bool:
    highs = df1["high"].tail(n + 1).values
    return len(highs) == n + 1 and all(highs[i] > highs[i - 1] for i in range(1, n + 1))


def _lower_lows(df1: pd.DataFrame, n: int) -> bool:
    lows = df1["low"].tail(n + 1).values
    return len(lows) == n + 1 and all(lows[i] < lows[i - 1] for i in range(1, n + 1))


def _touched_vwap_and_bounced(df5: pd.DataFrame, vwap: pd.Series, threshold: float) -> bool:
    window = min(10, len(df5))
    recent_lows  = df5["low"].tail(window).values
    recent_vwaps = vwap.tail(window).values
    current_close = float(df5["close"].iloc[-1])
    current_vwap  = float(vwap.iloc[-1])
    touched = any(
        abs(low - vw) / vw <= threshold and low >= vw * (1 - threshold)
        for low, vw in zip(recent_lows, recent_vwaps)
    )
    return touched and current_close > current_vwap


def _touched_vwap_and_rejected(df5: pd.DataFrame, vwap: pd.Series, threshold: float) -> bool:
    window = min(10, len(df5))
    recent_highs = df5["high"].tail(window).values
    recent_vwaps = vwap.tail(window).values
    current_close = float(df5["close"].iloc[-1])
    current_vwap  = float(vwap.iloc[-1])
    rejected = any(
        abs(high - vw) / vw <= threshold and high <= vw * (1 + threshold)
        for high, vw in zip(recent_highs, recent_vwaps)
    )
    return rejected and current_close < current_vwap


def _spy_is_bullish() -> tuple[bool | None, float | None]:
    """Returns (is_bullish, vwap_dist_pct).
    True = SPY above its daily VWAP. False = below. None = data unavailable."""
    df = _fetch_bars("SPY", "5m", "5d")
    if df is None:
        return None, None
    today    = datetime.datetime.now(tz=ET).date()
    df_today = df[df.index.date == today]
    if len(df_today) < 3:
        return None, None
    vwap      = _vwap(df_today)
    price     = float(df_today["close"].iloc[-1])
    vwap_val  = float(vwap.iloc[-1])
    dist_pct  = round((price - vwap_val) / vwap_val * 100, 2) if vwap_val else None
    return price > vwap_val, dist_pct


# ---------------------------------------------------------------------------
# Position sizing & confidence
# ---------------------------------------------------------------------------

def _position_size(entry: float, stop: float) -> int:
    risk_per_share = abs(entry - stop)
    if risk_per_share <= 0:
        return 0
    shares = int(config.MAX_RISK_USD / risk_per_share)
    return min(shares, int(config.ACCOUNT_SIZE / entry))


def _confidence(vol: float, rsi: float, signal: str) -> int:
    """0–100 score. Volume surge strength + RSI proximity to ideal."""
    vol_score = min(50, int((vol - 1.5) * 25))
    ideal_rsi = 62 if signal == "LONG" else 38
    rsi_score = max(0, 30 - int(abs(rsi - ideal_rsi) * 1.5))
    return min(100, max(0, 20 + vol_score + rsi_score))


def _reasoning(symbol: str, signal: str, price: float, vwap: float,
               rsi: float, ema9: float, ema21: float,
               vol_ratio: float, rvol: float, atr: float) -> str:
    vol_str = (f"RVOL {rvol:.1f}x vs same-time historical avg"
               if rvol > 0 else f"volume {vol_ratio:.1f}x above 20-bar avg")
    atr_str = f"ATR ${atr:.3f} sizing the stop."
    if signal == "LONG":
        return (
            f"Price ${price:.2f} bounced off VWAP ${vwap:.2f} with bullish EMA crossover "
            f"(EMA9 ${ema9:.2f} > EMA21 ${ema21:.2f}). "
            f"RSI {rsi:.1f} in momentum zone (50–75). "
            f"{vol_str} confirms institutional buying. {atr_str}"
        )
    else:
        return (
            f"Price ${price:.2f} rejected at VWAP ${vwap:.2f} with bearish EMA crossover "
            f"(EMA9 ${ema9:.2f} < EMA21 ${ema21:.2f}). "
            f"RSI {rsi:.1f} in bearish zone (25–50). "
            f"{vol_str} confirms distribution. {atr_str}"
        )


# ---------------------------------------------------------------------------
# Signal generation
# ---------------------------------------------------------------------------

def _analyze(symbol: str, cfg: dict | None = None) -> dict:
    """Returns a signal dict (has 'signal' key) or a skip dict (has 'skip_reason').
    cfg overrides specific config constants for live tuning."""
    if cfg is None:
        cfg = {}

    # Allow live overrides from config_override.json
    rsi_long_min  = cfg.get("RSI_LONG_MIN",   config.RSI_LONG_MIN)
    rsi_long_max  = cfg.get("RSI_LONG_MAX",   config.RSI_LONG_MAX)
    rsi_short_min = cfg.get("RSI_SHORT_MIN",  config.RSI_SHORT_MIN)
    rsi_short_max = cfg.get("RSI_SHORT_MAX",  config.RSI_SHORT_MAX)
    vol_surge_thr = cfg.get("VOLUME_SURGE",   config.VOLUME_SURGE)
    atr_mult      = cfg.get("ATR_MULTIPLIER", config.ATR_MULTIPLIER)

    df1 = _fetch_bars(symbol, "1m", "1d")
    df5 = _fetch_bars(symbol, "5m", "5d")

    if df5 is None or len(df5) < 22:
        return {"symbol": symbol, "skip_reason": "Insufficient 5m data"}

    if df1 is None:
        now_et = datetime.datetime.now(tz=ET)
        market_open = now_et.replace(
            hour=config.MARKET_OPEN_HOUR, minute=config.MARKET_OPEN_MINUTE,
            second=0, microsecond=0,
        )
        if now_et < market_open:
            reason = f"Pre-market: today's 1m bars unavailable before {config.MARKET_OPEN_HOUR}:{config.MARKET_OPEN_MINUTE:02d} AM ET"
        else:
            reason = "1m bar data unavailable (yfinance returned empty)"
        return {"symbol": symbol, "skip_reason": reason}

    # VWAP resets each trading day — use today's bars for it
    today        = datetime.datetime.now(tz=ET).date()
    df5_today    = df5[df5.index.date == today]
    df5_for_vwap = df5_today if len(df5_today) >= 3 else df5
    vwap5        = _vwap(df5_for_vwap)

    rsi       = _rsi(df5["close"])
    ema9      = _ema(df5["close"], 9)
    ema21     = _ema(df5["close"], 21)
    vol_ratio = _vol_ratio(df5)
    rvol_val  = _rvol(df5)

    # Use a larger window for ATR if today's bars are too few
    atr_df  = df5_for_vwap if len(df5_for_vwap) >= config.ATR_PERIOD else df5
    atr_val = _atr(atr_df)

    # Guard: NaN ATR propagates silently into stop prices — catch it early
    if not math.isfinite(atr_val) or atr_val <= 0:
        return {"symbol": symbol, "skip_reason": "ATR unavailable (< 14 bars)"}

    # Sparkline: last 30 closes on the 5m chart for the dashboard mini-chart
    sparkline = [round(float(v), 4) for v in df5["close"].tail(30).tolist()]

    # RVOL is more accurate than rolling vol_ratio when available
    effective_vol = rvol_val if rvol_val > 0 else vol_ratio
    vol_surge     = effective_vol >= vol_surge_thr

    price         = float(df5["close"].iloc[-1])
    current_vwap  = float(vwap5.iloc[-1])
    vwap_dist_pct = (price - current_vwap) / current_vwap

    above_vwap    = price > current_vwap
    bullish_cross = ema9 > ema21

    hh = _higher_highs(df1, config.HIGHER_LOWER_CANDLES) if len(df1) >= config.HIGHER_LOWER_CANDLES + 1 else False
    ll = _lower_lows(df1,  config.HIGHER_LOWER_CANDLES) if len(df1) >= config.HIGHER_LOWER_CANDLES + 1 else False

    vwap_bounce = _touched_vwap_and_bounced(df5_for_vwap, vwap5, config.VWAP_PULLBACK_PCT)
    vwap_reject = _touched_vwap_and_rejected(df5_for_vwap, vwap5, config.VWAP_PULLBACK_PCT)

    # ATR-based stops — dynamic, adapts to current volatility
    long_stop  = round(price - atr_mult * atr_val, 2)
    short_stop = round(price + atr_mult * atr_val, 2)

    # ── LONG ──────────────────────────────────────────────────────────
    long_conditions = {
        "above_vwap":   above_vwap,
        "rsi_ok":       rsi_long_min <= rsi <= rsi_long_max,
        "ema_bullish":  bullish_cross,
        "vol_surge":    vol_surge,
        "vwap_bounce":  vwap_bounce,
        "higher_highs": hh,
    }
    if all(long_conditions.values()):
        entry = price
        stop  = long_stop
        risk  = entry - stop
        if risk > 0:
            t1     = round(entry + risk, 2)
            t2     = round(entry + config.MIN_RR * risk, 2)
            shares = _position_size(entry, stop)
            if shares == 0:
                return {
                    "symbol":      symbol,
                    "skip_reason": f"ATR stop too wide (${atr_val:.4f}) — 0 shares fit in ${config.MAX_RISK_USD:.2f} risk budget",
                    "conditions": {
                        "long":  {k: bool(v) for k, v in long_conditions.items()},
                        "short": {},
                    },
                }
            conf   = _confidence(effective_vol, rsi, "LONG")
            return {
                "symbol":     symbol,
                "signal":     "LONG",
                "timestamp":  datetime.datetime.now(tz=ET).strftime("%H:%M:%S"),
                "price":      round(price, 2),
                "vwap":       round(current_vwap, 2),
                "vwap_dist":  f"{vwap_dist_pct:+.2%}",
                "rsi":        round(rsi, 1),
                "ema9":       round(ema9, 2),
                "ema21":      round(ema21, 2),
                "vol_ratio":  round(effective_vol, 2),
                "rvol":       rvol_val,
                "atr":        round(atr_val, 4),
                "entry":      round(entry, 2),
                "stop":       stop,
                "target_1":   t1,
                "target_2":   t2,
                "rr":         config.MIN_RR,
                "shares":     shares,
                "cost":       round(shares * entry, 2),
                "risk_usd":   round(shares * risk, 2),
                "confidence": conf,
                "sparkline":  sparkline,
                "reasoning":  _reasoning(symbol, "LONG", price, current_vwap,
                                         rsi, ema9, ema21, vol_ratio, rvol_val, atr_val),
            }

    # ── SHORT ─────────────────────────────────────────────────────────
    short_conditions = {
        "below_vwap":  not above_vwap,
        "rsi_ok":      rsi_short_min <= rsi <= rsi_short_max,
        "ema_bearish": not bullish_cross,
        "vol_surge":   vol_surge,
        "vwap_reject": vwap_reject,
        "lower_lows":  ll,
    }
    if all(short_conditions.values()):
        entry = price
        stop  = short_stop
        risk  = stop - entry
        if risk > 0:
            t1     = round(entry - risk, 2)
            t2     = round(entry - config.MIN_RR * risk, 2)
            shares = _position_size(entry, stop)
            if shares == 0:
                return {
                    "symbol":      symbol,
                    "skip_reason": f"ATR stop too wide (${atr_val:.4f}) — 0 shares fit in ${config.MAX_RISK_USD:.2f} risk budget",
                    "conditions": {
                        "long":  {k: bool(v) for k, v in long_conditions.items()},
                        "short": {k: bool(v) for k, v in short_conditions.items()},
                    },
                }
            conf   = _confidence(effective_vol, rsi, "SHORT")
            return {
                "symbol":     symbol,
                "signal":     "SHORT",
                "timestamp":  datetime.datetime.now(tz=ET).strftime("%H:%M:%S"),
                "price":      round(price, 2),
                "vwap":       round(current_vwap, 2),
                "vwap_dist":  f"{vwap_dist_pct:+.2%}",
                "rsi":        round(rsi, 1),
                "ema9":       round(ema9, 2),
                "ema21":      round(ema21, 2),
                "vol_ratio":  round(effective_vol, 2),
                "rvol":       rvol_val,
                "atr":        round(atr_val, 4),
                "entry":      round(entry, 2),
                "stop":       stop,
                "target_1":   t1,
                "target_2":   t2,
                "rr":         config.MIN_RR,
                "shares":     shares,
                "cost":       round(shares * entry, 2),
                "risk_usd":   round(shares * risk, 2),
                "confidence": conf,
                "sparkline":  sparkline,
                "reasoning":  _reasoning(symbol, "SHORT", price, current_vwap,
                                         rsi, ema9, ema21, vol_ratio, rvol_val, atr_val),
            }

    # ── Skip ──────────────────────────────────────────────────────────
    failed_long  = [k for k, v in long_conditions.items()  if not v]
    failed_short = [k for k, v in short_conditions.items() if not v]
    fewer = failed_long if len(failed_long) <= len(failed_short) else failed_short
    bias  = "above" if above_vwap else "below"

    if not vol_surge:
        reason = f"Vol {effective_vol:.2f}x below {vol_surge_thr}x surge threshold"
    elif rsi > rsi_long_max:
        reason = f"RSI {rsi:.1f} overbought — wait for pullback"
    elif rsi < rsi_short_min:
        reason = f"RSI {rsi:.1f} oversold — wait for bounce"
    else:
        reason = f"{bias} VWAP | missing: {', '.join(fewer)}"

    print(f"  [{symbol}] SKIP  RSI={rsi:.1f}  vol={effective_vol:.2f}x  {reason}")
    return {
        "symbol":     symbol,
        "skip_reason": reason,
        "conditions": {
            "long":  {k: bool(v) for k, v in long_conditions.items()},
            "short": {k: bool(v) for k, v in short_conditions.items()},
        },
    }


# ---------------------------------------------------------------------------
# JSON output for dashboard (atomic write — prevents partial reads)
# ---------------------------------------------------------------------------

def _write_json(signals: list[dict] | None, skipped: list[dict] | None,
                watchlist: list[str], positions: list[dict] | None = None,
                spy_bullish: bool | None = None,
                spy_vwap_dist: float | None = None,
                daily_loss_pct: float = 0.0) -> None:
    """Write signals.json atomically via temp file + os.replace."""
    global _last_signals, _last_skipped
    if signals is not None:
        _last_signals = signals
        _last_skipped = skipped if skipped is not None else []

    now     = datetime.datetime.now(tz=ET)
    is_open = _market_is_open()
    payload = {
        "last_updated":    now.strftime("%Y-%m-%d %H:%M:%S ET"),
        "last_updated_ts": int(now.timestamp()),
        "market_status":   "OPEN" if is_open else "CLOSED",
        "watchlist":       watchlist,
        "spy_bullish":     spy_bullish,
        "spy_vwap_dist":   spy_vwap_dist,
        "account": {
            "size":                  config.ACCOUNT_SIZE,
            "max_risk_usd":          config.MAX_RISK_USD,
            "max_risk_pct":          config.MAX_RISK_PCT * 100,
            "daily_loss_pct":        daily_loss_pct,
            "daily_loss_limit_pct":  config.MAX_DAILY_LOSS_PCT * 100,
        },
        "session": {
            "scans":          _session["scans"],
            "total_signals":  _session["total_signals"],
            "unique_symbols": len(_session_symbols),
            "long_count":     _session["long_count"],
            "short_count":    _session["short_count"],
        },
        "positions": positions if positions is not None else [],
        "signals":   _last_signals,
        "skipped":   _last_skipped,
    }

    # Atomic write: write to temp, then replace — no partial reads
    tmp_fd, tmp_path = tempfile.mkstemp(dir=_HERE, suffix=".tmp")
    try:
        with os.fdopen(tmp_fd, "w") as f:
            json.dump(payload, f, indent=2)
        os.replace(tmp_path, _SIGNALS_FILE)
    except Exception:
        try:
            os.unlink(tmp_path)
        except Exception:
            pass
        raise


# ---------------------------------------------------------------------------
# Watchlist loader
# ---------------------------------------------------------------------------

def _load_watchlist(quiet: bool = False) -> list[str]:
    try:
        lines   = _WL_FILE.read_text().splitlines()
        tickers = [l.strip().upper() for l in lines if l.strip()]
        if not tickers and not quiet:
            print("[scanner] watchlist.txt is empty. Run screener.py first.")
        return tickers
    except FileNotFoundError:
        if not quiet:
            print("[scanner] watchlist.txt not found. Run screener.py first.")
        return []


# ---------------------------------------------------------------------------
# Display
# ---------------------------------------------------------------------------

def _print_signal(sig: dict) -> None:
    direction = "LONG ^" if sig["signal"] == "LONG" else "SHORT v"
    rvol_line = (f"  RVOL:     {sig['rvol']:.2f}x same-time historical avg\n"
                 if sig.get("rvol", 0) > 0 else "")
    print(
        f"\n  *** {sig['symbol']} {direction} ***\n"
        f"  Price:    ${sig['price']:.2f}   VWAP: ${sig['vwap']:.2f}  ({sig['vwap_dist']})\n"
        f"  RSI:      {sig['rsi']}          EMA9: ${sig['ema9']:.2f}  EMA21: ${sig['ema21']:.2f}\n"
        f"  Volume:   {sig['vol_ratio']:.2f}x baseline   Confidence: {sig['confidence']}%\n"
        f"{rvol_line}"
        f"  ATR:      ${sig.get('atr', 0):.4f}\n"
        f"  ---\n"
        f"  Entry:    ${sig['entry']:.2f}\n"
        f"  Stop:     ${sig['stop']:.2f}    Risk/share: ${abs(sig['entry']-sig['stop']):.2f}\n"
        f"  Target 1: ${sig['target_1']:.2f}   (1:1 R)\n"
        f"  Target 2: ${sig['target_2']:.2f}   ({config.MIN_RR:.0f}:1 R)\n"
        f"  ---\n"
        f"  Shares:   {sig['shares']}   Cost: ${sig['cost']:.2f}   Max risk: ${sig['risk_usd']:.2f}\n"
        f"  Reason:   {sig['reasoning']}"
    )


# ---------------------------------------------------------------------------
# Market hours
# ---------------------------------------------------------------------------

def _market_is_open() -> bool:
    now = datetime.datetime.now(tz=ET)
    if now.weekday() >= 5:
        return False
    if now.date() in config.US_MARKET_HOLIDAYS:
        return False
    open_dt  = now.replace(hour=config.MARKET_OPEN_HOUR,  minute=config.MARKET_OPEN_MINUTE,  second=0, microsecond=0)
    close_dt = now.replace(hour=config.MARKET_CLOSE_HOUR, minute=0, second=0, microsecond=0)
    return open_dt <= now < close_dt


# ---------------------------------------------------------------------------
# Scan cycle
# ---------------------------------------------------------------------------

def _run_scan(watchlist: list[str], auto_order: bool = False) -> None:
    global _ordered_symbols, _order_date, _session_symbols, _session_date

    # Reset all session counters and symbol set on a new trading day
    today = datetime.datetime.now(tz=ET).date()
    if _session_date != today:
        _session_symbols          = set()
        _session_date             = today
        _session["scans"]         = 0
        _session["total_signals"] = 0
        _session["long_count"]    = 0
        _session["short_count"]   = 0
        print(f"[scanner] New trading day ({today}) — session counters reset.")

    _session["scans"] += 1
    ts = datetime.datetime.now(tz=ET).strftime("%H:%M:%S ET")
    print(f"\n[scanner] === Scan #{_session['scans']} at {ts} | {len(watchlist)} tickers ===")

    # Load config overrides for this cycle (live tunable without restart)
    cfg = _load_cfg_overrides()

    # Daily loss guard
    loss_breached, daily_loss_pct = _check_daily_loss()
    if loss_breached:
        print(f"[scanner] ⚠  Daily loss limit reached ({daily_loss_pct:.1f}%). Scanning only — no new orders.")

    # SPY market filter (fetch once per cycle)
    spy_bullish, spy_vwap_dist = _spy_is_bullish()
    if spy_bullish is not None:
        spy_str    = "bullish ▲" if spy_bullish else "BEARISH ▼"
        suppressed = not spy_bullish and config.SPY_FILTER_LONG
        dist_str   = f" ({spy_vwap_dist:+.2f}%)" if spy_vwap_dist is not None else ""
        print(f"[scanner] SPY: {spy_str}{dist_str}" + (" — LONG signals suppressed" if suppressed else ""))

    # Open positions (for max-position guard + dashboard display)
    global _last_fmt_positions
    raw_positions        = _get_positions()
    open_count           = len(raw_positions)
    trades               = _load_trades()
    fmt_positions        = _format_positions(raw_positions, trades)
    _last_fmt_positions  = fmt_positions

    signals: list[dict] = []
    skipped: list[dict] = []

    for symbol in watchlist:
        result = _analyze(symbol, cfg)
        if "signal" in result:
            # SPY filter: suppress LONG signals when SPY is below its VWAP
            if (result["signal"] == "LONG"
                    and config.SPY_FILTER_LONG
                    and spy_bullish is False):
                skipped.append({
                    "symbol":     result["symbol"],
                    "reason":     "LONG suppressed — SPY below VWAP",
                    "conditions": {},
                })
            else:
                signals.append(result)
        else:
            skipped.append({
                "symbol":     result["symbol"],
                "reason":     result.get("skip_reason", ""),
                "conditions": result.get("conditions", {}),
            })

    # Update session stats
    _session["total_signals"] += len(signals)
    _session["long_count"]    += sum(1 for s in signals if s["signal"] == "LONG")
    _session["short_count"]   += sum(1 for s in signals if s["signal"] == "SHORT")
    for s in signals:
        _session_symbols.add(s["symbol"])

    # Terminal output
    print(f"\n{'='*56}")
    if signals:
        print(f"  SIGNALS FOUND: {len(signals)}")

        # Reset per-day order dedup
        if _order_date != today:
            _ordered_symbols = set()
            _order_date = today

        for sig in signals:
            _print_signal(sig)
            if auto_order and sig["shares"] > 0 and not loss_breached:
                if sig["symbol"] in _ordered_symbols:
                    print(f"  [order] {sig['symbol']} already ordered today — skipping duplicate.")
                elif open_count >= config.MAX_CONCURRENT_POSITIONS:
                    print(f"  [order] {sig['symbol']} skipped — max {config.MAX_CONCURRENT_POSITIONS} concurrent positions reached.")
                else:
                    side = "buy" if sig["signal"] == "LONG" else "sell"
                    if _place_order(sig["symbol"], side, sig["shares"], sig["stop"], sig["entry"]):
                        _ordered_symbols.add(sig["symbol"])
                        open_count += 1
    else:
        print("  No signals this cycle.")
    print(f"{'='*56}\n")

    _write_json(signals, skipped, watchlist, fmt_positions, spy_bullish, spy_vwap_dist, daily_loss_pct)
    print(f"[scanner] signals.json updated.")


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def main(auto_order: bool = False) -> None:
    global _start_equity

    watchlist = _load_watchlist()
    if not watchlist:
        return

    # Record start-of-day equity for daily loss tracking
    if config.ALPACA_API_KEY:
        account = _get_account()
        if account:
            try:
                _start_equity = float(account["equity"])
                print(f"[scanner] Start equity: ${_start_equity:.2f}")
            except Exception:
                pass

    print(f"[scanner] Watching: {', '.join(watchlist)}")
    print(f"[scanner] Account: ${config.ACCOUNT_SIZE}  Max risk/trade: ${config.MAX_RISK_USD}")
    print(f"[scanner] Auto-order: {'ON' if auto_order else 'OFF'}")
    print(f"[scanner] Max positions: {config.MAX_CONCURRENT_POSITIONS}  "
          f"Daily loss limit: {config.MAX_DAILY_LOSS_PCT*100:.0f}%")
    print(f"[scanner] SPY filter (long): {'ON' if config.SPY_FILTER_LONG else 'OFF'}")
    print(f"[scanner] Dashboard: open dashboard.html (serve with: python -m http.server 8080)")
    print("[scanner] Press Ctrl-C to stop.\n")

    interval = config.SCAN_INTERVAL_MIN * 60

    while True:
        try:
            # Reload watchlist.txt each cycle so dashboard edits take effect immediately.
            reloaded = _load_watchlist(quiet=True)
            if reloaded and reloaded != watchlist:
                print(f"[scanner] Watchlist updated: {', '.join(reloaded)}")
            if reloaded:
                watchlist = reloaded

            if _market_is_open():
                _run_scan(watchlist, auto_order=auto_order)
            else:
                print(f"[scanner] Market closed ({datetime.datetime.now(tz=ET).strftime('%H:%M ET')})")
                _write_json(None, None, watchlist, _last_fmt_positions)
            time.sleep(interval)
        except KeyboardInterrupt:
            print("\n[scanner] Stopped.")
            break
        except Exception as exc:
            print(f"[scanner] Error: {exc}")
            time.sleep(interval)


if __name__ == "__main__":
    main(auto_order=False)
