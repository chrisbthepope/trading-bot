# =============================================================================
# screener.py — Pre-market screener (run at 9:00 AM ET)
#
# Scans the seed watchlist via yfinance, filters by price / volume / exchange,
# ranks by pre-market volume + pre-market % move, writes top N to watchlist.txt
# =============================================================================

import datetime
import os
import pathlib
import tempfile
import zoneinfo
from concurrent.futures import ThreadPoolExecutor, as_completed

import yfinance as yf

import config

ET = zoneinfo.ZoneInfo("America/New_York")
_WL_PATH = pathlib.Path(__file__).parent / config.WATCHLIST_FILE


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_ticker_data(symbol: str) -> dict | None:
    """
    Fetch the key fields needed to screen one ticker.
    Returns None if the ticker is invalid, delisted, or missing data.
    """
    try:
        tk   = yf.Ticker(symbol)
        info = tk.info  # full metadata (slow but needed for exchange + avg volume)

        # --- Exchange filter ---
        exchange = info.get("exchange", "")
        if exchange not in config.VALID_EXCHANGES:
            return None

        # --- Price filter ---
        price = info.get("currentPrice") or info.get("regularMarketPrice") or 0.0
        if not (config.MIN_PRICE <= price <= config.MAX_PRICE):
            return None

        # --- Volume filter (3-month average daily volume) ---
        avg_vol = info.get("averageVolume") or info.get("averageVolume10days") or 0
        if avg_vol < config.MIN_AVG_VOLUME:
            return None

        # --- Pre-market data ---
        # Fetch today's 1-min bars including pre/post market
        now      = datetime.datetime.now(tz=ET)
        bars     = tk.history(period="1d", interval="1m", prepost=True)

        if bars.empty:
            return None

        # Make sure the index is ET-aware
        if bars.index.tz is None:
            bars.index = bars.index.tz_localize("UTC").tz_convert(ET)
        else:
            bars.index = bars.index.tz_convert(ET)

        market_open = now.replace(
            hour=config.MARKET_OPEN_HOUR,
            minute=config.MARKET_OPEN_MINUTE,
            second=0, microsecond=0,
        )

        # Pre-market bars = everything before 9:30 AM today
        premarket = bars[bars.index < market_open]

        prev_close = info.get("regularMarketPreviousClose") or info.get("previousClose") or 0.0

        if premarket.empty or prev_close == 0:
            pm_volume     = 0
            pm_pct_change = 0.0
        else:
            pm_volume     = int(premarket["Volume"].sum())
            pm_last_price = float(premarket["Close"].iloc[-1])
            pm_pct_change = (pm_last_price - prev_close) / prev_close * 100

        return {
            "symbol":        symbol,
            "price":         round(price, 2),
            "avg_volume":    avg_vol,
            "exchange":      exchange,
            "pm_volume":     pm_volume,
            "pm_pct_change": round(pm_pct_change, 2),
        }

    except Exception as exc:
        print(f"  error: {exc}")
        return None


def _rank_score(row: dict, max_vol: float, max_pct: float) -> float:
    """
    Composite rank score — volume (0-1) + directional % move (0-1).
    Positive pre-market moves score higher than negative ones because
    the strategy is long-biased; a -8% mover is ranked lower than a +8% mover.
    """
    vol_score = row["pm_volume"] / max_vol if max_vol > 0 else 0.0
    # Map [-max_pct, +max_pct] → [0, 1] so positive moves score near 1.0
    pct_score = (row["pm_pct_change"] / max_pct * 0.5 + 0.5) if max_pct > 0 else 0.5
    return 0.5 * vol_score + 0.5 * pct_score


# ---------------------------------------------------------------------------
# Main screener
# ---------------------------------------------------------------------------

def run_screener() -> list[str]:
    now = datetime.datetime.now(tz=ET)
    print(f"[screener] Starting pre-market scan at {now.strftime('%H:%M ET')} ...")

    # Timing warnings — pre-market data is only available 4:00–9:30 AM ET on trading days
    if now.weekday() >= 5:
        print("[screener] WARNING: Today is a weekend — no pre-market bars exist. "
              "Rankings will be based on zero pre-market volume (arbitrary order).")
    elif now.date() in config.US_MARKET_HOLIDAYS:
        print("[screener] WARNING: Today is a market holiday — no pre-market bars exist. "
              "Rankings will be based on zero pre-market volume (arbitrary order).")
    else:
        market_open = now.replace(
            hour=config.MARKET_OPEN_HOUR, minute=config.MARKET_OPEN_MINUTE,
            second=0, microsecond=0,
        )
        if now >= market_open:
            print(
                f"[screener] WARNING: Market has already opened ({now.strftime('%H:%M ET')}). "
                "Pre-market volume data will be complete but rankings reflect pre-open activity, "
                "not current intraday action. Run before 9:30 AM ET for best results."
            )
        elif now.hour < 4:
            print("[screener] WARNING: Pre-market has not opened yet (before 4:00 AM ET). "
                  "Pre-market bars may be empty.")

    print(f"[screener] Scanning {len(config.SEED_WATCHLIST)} seed tickers "
          f"(parallel, up to 8 at a time) ...")

    candidates: list[dict] = []

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = {executor.submit(_get_ticker_data, sym): sym
                   for sym in config.SEED_WATCHLIST}
        for future in as_completed(futures):
            sym = futures[future]
            try:
                data = future.result(timeout=20)
            except Exception:
                data = None
            if data:
                candidates.append(data)
                print(
                    f"[screener]   {sym:<6s} OK  ${data['price']}  "
                    f"vol={data['avg_volume']:,}  "
                    f"PM vol={data['pm_volume']:,}  PM chg={data['pm_pct_change']:+.1f}%"
                )
            else:
                print(f"[screener]   {sym:<6s} skipped (no data / filtered / timeout)")

    if not candidates:
        print("[screener] No candidates passed filters. watchlist.txt not updated.")
        return []

    # Normalize across candidates so volume and % move are weighted equally
    max_vol = max(c["pm_volume"]              for c in candidates) or 1.0
    max_pct = max(abs(c["pm_pct_change"])     for c in candidates) or 1.0
    candidates.sort(key=lambda c: _rank_score(c, max_vol, max_pct), reverse=True)
    top = candidates[: config.TOP_N]
    tickers = [c["symbol"] for c in top]

    # Write watchlist.txt atomically — no partial reads if screener crashes mid-write
    tmp_fd, tmp_path = tempfile.mkstemp(dir=_WL_PATH.parent, suffix=".tmp")
    try:
        with os.fdopen(tmp_fd, "w") as f:
            for sym in tickers:
                f.write(sym + "\n")
        os.replace(tmp_path, _WL_PATH)
    except Exception:
        try:
            os.unlink(tmp_path)
        except Exception:
            pass
        raise

    print(f"\n[screener] Top {len(tickers)} tickers written to {config.WATCHLIST_FILE}:")
    for c in top:
        print(
            f"  {c['symbol']:<6s}  ${c['price']:.2f}  "
            f"PM vol {c['pm_volume']:>10,}  PM chg {c['pm_pct_change']:+.1f}%"
        )

    return tickers


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    run_screener()
