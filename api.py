# =============================================================================
# api.py — Local analysis API server (port 8081)
#
# Provides full technical + fundamental analysis for any ticker via yfinance.
# Run alongside scanner.py:  python api.py
# Usage: GET http://localhost:8081/analyze?symbol=AAPL
# Endpoints:
#   GET  /analyze?symbol=XXX  — full technical + fundamental analysis
#   GET  /watchlist           — list current watchlist
#   POST /watchlist           — add/remove symbol from watchlist
#   GET  /trades              — trade journal (trades.csv)
#   GET  /config              — current config values (with overrides)
#   POST /config              — write config_override.json
#   GET  /ping                — health check
# =============================================================================

import atexit
import csv
import datetime
import json
import pathlib
import threading
import zoneinfo
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import pandas as pd
import yfinance as yf

import config

ET = zoneinfo.ZoneInfo("America/New_York")

# ---------------------------------------------------------------------------
# File paths (always relative to this file — safe regardless of cwd)
# ---------------------------------------------------------------------------

_HERE            = pathlib.Path(__file__).parent
_WL_FILE         = _HERE / config.WATCHLIST_FILE
_JOURNAL_FILE    = _HERE / "trades.csv"
_CFG_OVERRIDE    = _HERE / "config_override.json"

# ---------------------------------------------------------------------------
# Simple in-memory response cache (60-second TTL)
# ---------------------------------------------------------------------------
_cache: dict[str, tuple[float, dict]] = {}   # symbol → (timestamp, result)
_cache_lock   = threading.Lock()
# LRU-capped dict — max 200 entries; oldest evicted when limit reached
_symbol_locks: OrderedDict[str, threading.Lock] = OrderedDict()
_sym_lock_mtx  = threading.Lock()               # protects _symbol_locks dict
_MAX_SYM_LOCKS = 200
_CACHE_TTL     = 60   # seconds
_FETCH_TIMEOUT = 30   # seconds before giving up on a yfinance call

_executor = ThreadPoolExecutor(max_workers=4)
atexit.register(_executor.shutdown, wait=False)

_wl_lock  = threading.Lock()
_cfg_lock = threading.Lock()


def _get_symbol_lock(symbol: str) -> threading.Lock:
    with _sym_lock_mtx:
        if symbol in _symbol_locks:
            _symbol_locks.move_to_end(symbol)
            return _symbol_locks[symbol]
        lock = threading.Lock()
        _symbol_locks[symbol] = lock
        if len(_symbol_locks) > _MAX_SYM_LOCKS:
            _symbol_locks.popitem(last=False)  # evict least-recently-used
        return lock


# ---------------------------------------------------------------------------
# Analysis engine
# ---------------------------------------------------------------------------

def _prep(df: "pd.DataFrame") -> "pd.DataFrame":
    """Normalize column names and ensure ET-aware index."""
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df.columns = [c.lower() for c in df.columns]
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC").tz_convert(ET)
    else:
        df.index = df.index.tz_convert(ET)
    return df


def _safe(val, default=None):
    if val is None:
        return default
    try:
        if isinstance(val, float) and (val != val):   # NaN check
            return default
    except Exception:
        pass
    return val


def _bounced(df5: pd.DataFrame, vwap: pd.Series, threshold: float) -> bool:
    """Price touched VWAP from above and closed back above it."""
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


def _rejected(df5: pd.DataFrame, vwap: pd.Series, threshold: float) -> bool:
    """Price touched VWAP from below and closed back below it."""
    window = min(10, len(df5))
    recent_highs = df5["high"].tail(window).values
    recent_vwaps = vwap.tail(window).values
    current_close = float(df5["close"].iloc[-1])
    current_vwap  = float(vwap.iloc[-1])
    touched = any(
        abs(high - vw) / vw <= threshold and high <= vw * (1 + threshold)
        for high, vw in zip(recent_highs, recent_vwaps)
    )
    return touched and current_close < current_vwap


def _hh(df1m: pd.DataFrame, n: int) -> bool:
    highs = df1m["high"].tail(n + 1).values
    return len(highs) == n + 1 and all(highs[i] > highs[i - 1] for i in range(1, n + 1))


def _ll(df1m: pd.DataFrame, n: int) -> bool:
    lows = df1m["low"].tail(n + 1).values
    return len(lows) == n + 1 and all(lows[i] < lows[i - 1] for i in range(1, n + 1))


def analyze_symbol(symbol: str) -> dict:
    symbol = symbol.upper().strip()
    try:
        # Run all 4 network calls in parallel — cuts latency ~3-4×
        with ThreadPoolExecutor(max_workers=4) as pool:
            f_info = pool.submit(lambda: yf.Ticker(symbol).info)
            f5     = pool.submit(yf.download, symbol,
                                 period="5d",  interval="5m",  progress=False, auto_adjust=True)
            f1d    = pool.submit(yf.download, symbol,
                                 period="90d", interval="1d",  progress=False, auto_adjust=True)
            f1m    = pool.submit(yf.download, symbol,
                                 period="1d",  interval="1m",  progress=False, auto_adjust=True)
            info = f_info.result()
            df5  = f5.result()
            df1d = f1d.result()
            df1m = f1m.result()

        # ── Fundamental data ────────────────────────────────────────────
        fundamental = {
            "name":                   _safe(info.get("longName") or info.get("shortName"), symbol),
            "sector":                 _safe(info.get("sector"),    "N/A"),
            "industry":               _safe(info.get("industry"),  "N/A"),
            "exchange":               _safe(info.get("exchange"),  "N/A"),
            "market_cap":             _safe(info.get("marketCap")),
            "current_price":          _safe(info.get("currentPrice") or info.get("regularMarketPrice")),
            "previous_close":         _safe(info.get("previousClose") or info.get("regularMarketPreviousClose")),
            "day_change_pct":         None,
            "trailing_pe":            _safe(info.get("trailingPE")),
            "forward_pe":             _safe(info.get("forwardPE")),
            "price_to_book":          _safe(info.get("priceToBook")),
            "price_to_sales":         _safe(info.get("priceToSalesTrailing12Months")),
            "ev_to_ebitda":           _safe(info.get("enterpriseToEbitda")),
            "dividend_yield":         _safe(info.get("dividendYield")),
            "beta":                   _safe(info.get("beta")),
            "week52_high":            _safe(info.get("fiftyTwoWeekHigh")),
            "week52_low":             _safe(info.get("fiftyTwoWeekLow")),
            "avg_volume":             _safe(info.get("averageVolume")),
            "float_shares":           _safe(info.get("floatShares")),
            "short_ratio":            _safe(info.get("shortRatio")),
            "short_pct_float":        _safe(info.get("shortPercentOfFloat")),
            "institutional_pct":      _safe(info.get("heldPercentInstitutions")),
            "insider_pct":            _safe(info.get("heldPercentInsiders")),
            "revenue_growth":         _safe(info.get("revenueGrowth")),
            "earnings_growth":        _safe(info.get("earningsGrowth")),
            "gross_margins":          _safe(info.get("grossMargins")),
            "operating_margins":      _safe(info.get("operatingMargins")),
            "profit_margins":         _safe(info.get("profitMargins")),
            "return_on_equity":       _safe(info.get("returnOnEquity")),
            "return_on_assets":       _safe(info.get("returnOnAssets")),
            "debt_to_equity":         _safe(info.get("debtToEquity")),
            "current_ratio":          _safe(info.get("currentRatio")),
            "analyst_rating":         _safe(info.get("recommendationKey"), "N/A"),
            "analyst_count":          _safe(info.get("numberOfAnalystOpinions")),
            "target_price":           _safe(info.get("targetMeanPrice")),
            "description":            (_safe(info.get("longBusinessSummary"), "") or "")[:500],
        }

        # Day change %
        cp = fundamental["current_price"]
        pc = fundamental["previous_close"]
        if cp and pc and pc != 0:
            fundamental["day_change_pct"] = round((cp - pc) / pc * 100, 2)

        # ── Bar data ─────────────────────────────────────────────────────
        # (df5, df1d, df1m already fetched in parallel above)
        technical = {}

        if not df5.empty:
            df5 = _prep(df5)

            # VWAP must reset each trading day — use today's bars only
            today_date  = datetime.datetime.now(tz=ET).date()
            df5_today   = df5[df5.index.date == today_date]
            vwap_df     = df5_today if len(df5_today) >= 3 else df5

            price        = float(df5["close"].iloc[-1])
            tp           = (vwap_df["high"] + vwap_df["low"] + vwap_df["close"]) / 3
            vwap_series  = (tp * vwap_df["volume"]).cumsum() / vwap_df["volume"].cumsum()
            current_vwap = float(vwap_series.iloc[-1])

            # RSI (Wilder)
            delta    = df5["close"].diff()
            avg_gain = delta.clip(lower=0).ewm(com=13, min_periods=14).mean()
            avg_loss = (-delta).clip(lower=0).ewm(com=13, min_periods=14).mean()
            rs       = avg_gain / avg_loss
            rsi      = float((100 - 100 / (1 + rs)).iloc[-1])

            ema9  = float(df5["close"].ewm(span=9,  adjust=False).mean().iloc[-1])
            ema21 = float(df5["close"].ewm(span=21, adjust=False).mean().iloc[-1])

            avg_vol   = df5["volume"].rolling(20).mean().iloc[-1]
            vol_ratio = float(df5["volume"].iloc[-1] / avg_vol) if avg_vol > 0 else 0.0

            # Sparkline: last 30 5m closes
            sparkline = [round(float(v), 4) for v in df5["close"].tail(30).tolist()]

            technical.update({
                "price":       round(price, 4),
                "vwap":        round(current_vwap, 4),
                "vwap_dist":   round((price - current_vwap) / current_vwap * 100, 2),
                "rsi":         round(rsi, 1),
                "ema9":        round(ema9, 4),
                "ema21":       round(ema21, 4),
                "vol_ratio":   round(vol_ratio, 2),
                "above_vwap":  price > current_vwap,
                "bullish_ema": ema9 > ema21,
                "vol_surge":   vol_ratio >= config.VOLUME_SURGE,
                "sparkline":   sparkline,
            })

            # Compute vwap_bounce / vwap_reject from 5m bars
            if len(vwap_df) >= 3:
                technical["vwap_bounce"] = _bounced(vwap_df, vwap_series, config.VWAP_PULLBACK_PCT)
                technical["vwap_reject"] = _rejected(vwap_df, vwap_series, config.VWAP_PULLBACK_PCT)
            else:
                technical["vwap_bounce"] = False
                technical["vwap_reject"] = False

        if not df1d.empty:
            df1d = _prep(df1d)

            if len(df1d) >= 20:
                sma20     = float(df1d["close"].rolling(20).mean().iloc[-1])
                std20     = float(df1d["close"].rolling(20).std().iloc[-1])
                technical["sma20"]    = round(sma20, 4)
                technical["bb_upper"] = round(sma20 + 2 * std20, 4)
                technical["bb_lower"] = round(sma20 - 2 * std20, 4)
                technical["bb_mid"]   = round(sma20, 4)

            if len(df1d) >= 50:
                technical["sma50"] = round(float(df1d["close"].rolling(50).mean().iloc[-1]), 4)

            if len(df1d) >= 26:
                ema12      = df1d["close"].ewm(span=12, adjust=False).mean()
                ema26      = df1d["close"].ewm(span=26, adjust=False).mean()
                macd_line  = ema12 - ema26
                sig_line   = macd_line.ewm(span=9, adjust=False).mean()
                technical["macd"]         = round(float(macd_line.iloc[-1]), 4)
                technical["macd_signal"]  = round(float(sig_line.iloc[-1]), 4)
                technical["macd_hist"]    = round(float((macd_line - sig_line).iloc[-1]), 4)
                technical["macd_bullish"] = float(macd_line.iloc[-1]) > float(sig_line.iloc[-1])

            if "sma20" in technical and "sma50" in technical:
                technical["golden_cross"] = technical["sma20"] > technical["sma50"]

        # Compute higher_highs / lower_lows from 1m bars (today only)
        if not df1m.empty:
            df1m = _prep(df1m)
            today_date = datetime.datetime.now(tz=ET).date()
            df1m = df1m[df1m.index.date == today_date]
            n = config.HIGHER_LOWER_CANDLES
            if len(df1m) >= n + 1:
                technical["higher_highs"] = _hh(df1m, n)
                technical["lower_lows"]   = _ll(df1m, n)
            else:
                technical["higher_highs"] = False
                technical["lower_lows"]   = False
        else:
            technical["higher_highs"] = False
            technical["lower_lows"]   = False

        # ── Scanner conditions (using scanner rules from config) ─────────
        rsi_val   = technical.get("rsi", 0)
        conditions = {
            "long": {
                "above_vwap":   technical.get("above_vwap",    False),
                "rsi_ok":       config.RSI_LONG_MIN <= rsi_val <= config.RSI_LONG_MAX,
                "ema_bullish":  technical.get("bullish_ema",   False),
                "vol_surge":    technical.get("vol_surge",     False),
                "vwap_bounce":  technical.get("vwap_bounce",   False),
                "higher_highs": technical.get("higher_highs",  False),
            },
            "short": {
                "below_vwap":   not technical.get("above_vwap", True),
                "rsi_ok":       config.RSI_SHORT_MIN <= rsi_val <= config.RSI_SHORT_MAX,
                "ema_bearish":  not technical.get("bullish_ema", True),
                "vol_surge":    technical.get("vol_surge",     False),
                "vwap_reject":  technical.get("vwap_reject",   False),
                "lower_lows":   technical.get("lower_lows",    False),
            },
        }

        return {
            "symbol":      symbol,
            "status":      "ok",
            "fundamental": fundamental,
            "technical":   technical,
            "conditions":  conditions,
            "timestamp":   datetime.datetime.now(tz=ET).strftime("%Y-%m-%d %H:%M:%S ET"),
        }

    except Exception as exc:
        return {"symbol": symbol, "status": "error", "error": str(exc)}


# ---------------------------------------------------------------------------
# Watchlist helpers (read/write watchlist.txt)
# ---------------------------------------------------------------------------

def _read_watchlist() -> list[str]:
    try:
        lines = _WL_FILE.read_text().splitlines()
        return [l.strip().upper() for l in lines if l.strip()]
    except FileNotFoundError:
        return []


def _write_watchlist(action: str, symbol: str) -> list[str]:
    with _wl_lock:
        wl = _read_watchlist()
        if action == "add" and symbol not in wl:
            wl.append(symbol)
        elif action == "remove":
            wl = [s for s in wl if s != symbol]
        _WL_FILE.write_text("\n".join(wl) + ("\n" if wl else ""))
        return wl


# ---------------------------------------------------------------------------
# Trade journal helpers (read trades.csv)
# ---------------------------------------------------------------------------

def _read_trades() -> list[dict]:
    if not _JOURNAL_FILE.exists():
        return []
    try:
        with open(_JOURNAL_FILE, newline="") as f:
            reader = csv.DictReader(f)
            return list(reader)
    except Exception:
        return []


# ---------------------------------------------------------------------------
# Config helpers (merge config.py defaults with config_override.json)
# ---------------------------------------------------------------------------

_CONFIG_DEFAULTS = {
    "RSI_LONG_MIN":   config.RSI_LONG_MIN,
    "RSI_LONG_MAX":   config.RSI_LONG_MAX,
    "RSI_SHORT_MIN":  config.RSI_SHORT_MIN,
    "RSI_SHORT_MAX":  config.RSI_SHORT_MAX,
    "VOLUME_SURGE":   config.VOLUME_SURGE,
    "ATR_MULTIPLIER": config.ATR_MULTIPLIER,
    "MIN_RR":         config.MIN_RR,
    "MAX_RISK_PCT":   config.MAX_RISK_PCT,
}

_CONFIG_BOUNDS = {
    "RSI_LONG_MIN":   (0,   100),
    "RSI_LONG_MAX":   (0,   100),
    "RSI_SHORT_MIN":  (0,   100),
    "RSI_SHORT_MAX":  (0,   100),
    "VOLUME_SURGE":   (1.0, 10.0),
    "ATR_MULTIPLIER": (0.5, 5.0),
    "MIN_RR":         (1.0, 5.0),
    "MAX_RISK_PCT":   (0.005, 0.10),
}


def _read_config() -> dict:
    """Return merged config: defaults + any overrides from config_override.json."""
    merged = dict(_CONFIG_DEFAULTS)
    if _CFG_OVERRIDE.exists():
        try:
            with open(_CFG_OVERRIDE) as f:
                merged.update(json.load(f))
        except Exception:
            pass
    return merged


def _write_config(overrides: dict) -> tuple[dict, list[str]]:
    """Validate and write config_override.json. Returns (merged config, list of unknown keys)."""
    validated = {}
    unknown   = []
    for key, val in overrides.items():
        if key not in _CONFIG_BOUNDS:
            unknown.append(key)
            continue
        lo, hi = _CONFIG_BOUNDS[key]
        try:
            val = float(val)
        except (TypeError, ValueError):
            raise ValueError(f"Invalid value for {key}: {val!r}")
        if not (lo <= val <= hi):
            raise ValueError(f"{key} must be between {lo} and {hi}, got {val}")
        validated[key] = val

    with _cfg_lock:
        existing = {}
        if _CFG_OVERRIDE.exists():
            try:
                with open(_CFG_OVERRIDE) as f:
                    existing = json.load(f)
            except Exception:
                pass
        existing.update(validated)
        with open(_CFG_OVERRIDE, "w") as f:
            json.dump(existing, f, indent=2)

    return _read_config(), unknown


# ---------------------------------------------------------------------------
# HTTP handler
# ---------------------------------------------------------------------------

class AnalysisHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass  # suppress default Apache-style logging

    def do_OPTIONS(self):
        self.send_response(200)
        self._cors_headers()
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)

        if parsed.path == "/analyze":
            symbol = params.get("symbol", [""])[0].strip().upper()
            if not symbol:
                self._respond({"error": "Missing ?symbol= parameter"}, 400)
                return

            now = datetime.datetime.now(tz=ET).timestamp()

            # Return cached result if still fresh
            with _cache_lock:
                expired = [k for k, (ts, _) in _cache.items() if now - ts >= _CACHE_TTL]
                for k in expired:
                    del _cache[k]
                if symbol in _cache:
                    _, cached = _cache[symbol]
                    self._respond(cached)
                    return

            # Per-symbol lock prevents duplicate concurrent fetches
            sym_lock = _get_symbol_lock(symbol)
            with sym_lock:
                with _cache_lock:
                    if symbol in _cache:
                        _, cached = _cache[symbol]
                        self._respond(cached)
                        return

                print(f"[api] Analyzing {symbol} ...")
                try:
                    future = _executor.submit(analyze_symbol, symbol)
                    result = future.result(timeout=_FETCH_TIMEOUT)
                except FuturesTimeoutError:
                    result = {"symbol": symbol, "status": "error",
                              "error": "Request timed out — yfinance took too long"}
                except Exception as exc:
                    result = {"symbol": symbol, "status": "error", "error": str(exc)}

                if result.get("status") == "ok":
                    # Take timestamp after fetch completes so TTL is accurate
                    cache_ts = datetime.datetime.now(tz=ET).timestamp()
                    with _cache_lock:
                        _cache[symbol] = (cache_ts, result)

            print(f"[api] {symbol} — {result['status']}")
            self._respond(result)

        elif parsed.path == "/watchlist":
            wl = _read_watchlist()
            self._respond({"status": "ok", "watchlist": wl})

        elif parsed.path == "/trades":
            trades = _read_trades()
            self._respond({"status": "ok", "trades": trades})

        elif parsed.path == "/config":
            self._respond({"status": "ok", "config": _read_config()})

        elif parsed.path == "/ping":
            self._respond({"status": "ok"})

        else:
            self._respond({"error": "Not found"}, 404)

    def do_POST(self):
        parsed = urlparse(self.path)

        if parsed.path == "/watchlist":
            try:
                length = int(self.headers.get("Content-Length", 0))
                body   = json.loads(self.rfile.read(length))
                action = body.get("action", "").lower()
                symbol = (body.get("symbol") or "").strip().upper()
                if action not in ("add", "remove") or not symbol:
                    self._respond({"error": "Provide action=add|remove and symbol"}, 400)
                    return
                if not all(c.isalpha() or c in ".-" for c in symbol) or len(symbol) > 10:
                    self._respond({"error": "Invalid symbol"}, 400)
                    return
                wl = _write_watchlist(action, symbol)
                print(f"[api] watchlist {action}: {symbol} → {wl}")
                self._respond({"status": "ok", "watchlist": wl})
            except Exception as exc:
                self._respond({"error": str(exc)}, 500)

        elif parsed.path == "/config":
            try:
                length         = int(self.headers.get("Content-Length", 0))
                body           = json.loads(self.rfile.read(length))
                merged, unknown = _write_config(body)
                print(f"[api] config updated: {body}" + (f" (unknown keys ignored: {unknown})" if unknown else ""))
                resp = {"status": "ok", "config": merged}
                if unknown:
                    resp["warnings"] = [f"Unknown key ignored (check spelling): {k}" for k in unknown]
                self._respond(resp)
            except ValueError as exc:
                self._respond({"error": str(exc)}, 400)
            except Exception as exc:
                self._respond({"error": str(exc)}, 500)

        else:
            self._respond({"error": "Not found"}, 404)

    def _cors_headers(self):
        self.send_header("Access-Control-Allow-Origin",  "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")

    def _respond(self, data: dict, status: int = 200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type",   "application/json")
        self.send_header("Content-Length", str(len(body)))
        self._cors_headers()
        self.end_headers()
        self.wfile.write(body)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = 8081
    print(f"[api] Analysis server running on http://localhost:{port}")
    print(f"[api] Example: http://localhost:{port}/analyze?symbol=AAPL")
    print(f"[api] Trades:  http://localhost:{port}/trades")
    print(f"[api] Config:  http://localhost:{port}/config")
    print("[api] Press Ctrl-C to stop.\n")
    ThreadingHTTPServer(("", port), AnalysisHandler).serve_forever()
