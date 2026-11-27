#!/usr/bin/env python3
"""fetch_tv_prices.py — قیمت/حجم همه جفت‌های USDT از Binance (موازی، shard-based)"""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone

import requests
import pandas as pd
from tvDatafeed import TvDatafeed, Interval

from cpk_utils import save_df_as_cpk, append_df_to_monthly_cpk

PRICE_DIR = Path("data/prices")
PRICE_DIR.mkdir(parents=True, exist_ok=True)
SYMBOLS_FILE = Path("data/price_symbols.txt")

def fetch_binance_usdt_pairs():
    """گرفتن همه جفت‌های *USDT از screener با فیلتر Binance"""
    url = "https://scanner.tradingview.com/crypto/scan"
    payload = {
        "filter": [
            {"left": "exchange", "operation": "equal", "right": "BINANCE"},
            {"left": "name", "operation": "match", "right": "USDT"},
        ],
        "options": {"lang": "en"},
        "markets": ["crypto"],
        "columns": ["name"],
        "sort": {"sortBy": "name", "sortOrder": "asc"},
        "range": [0, 5000],
    }
    try:
        r = requests.post(url, json=payload, timeout=60)
        r.raise_for_status()
        data = r.json()
        symbols = [row["s"].split(":", 1)[1] for row in data.get("data", []) if ":" in row["s"]]
        print(f"🌐 Binance USDT pairs: {len(symbols)}")
        return symbols
    except Exception as e:
        print(f"❌ Screener failed: {e}")
        return []

FALLBACK = ["BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT","XRPUSDT","ADAUSDT","DOGEUSDT","AVAXUSDT","DOTUSDT","LINKUSDT"]

if SYMBOLS_FILE.exists():
    ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
    print(f"📂 Loaded {len(ALL_SYMBOLS)} from {SYMBOLS_FILE}")
else:
    fresh = fetch_binance_usdt_pairs()
    if fresh:
        ALL_SYMBOLS = fresh
        SYMBOLS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SYMBOLS_FILE.write_text("\n".join(fresh), encoding="utf-8")
    else:
        ALL_SYMBOLS = FALLBACK
    print(f"📋 Using {len(ALL_SYMBOLS)} symbols")

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
if SHARD_INDEX >= 0:
    SHARD_SYMBOLS = [s for i, s in enumerate(ALL_SYMBOLS) if i % SHARD_TOTAL == SHARD_INDEX]
    print(f"🔀 Shard {SHARD_INDEX+1}/{SHARD_TOTAL}: {len(SHARD_SYMBOLS)}")
else:
    SHARD_SYMBOLS = ALL_SYMBOLS

_CANDIDATES = {
    "1m":["in_1_minute"],"3m":["in_3_minute"],"5m":["in_5_minute"],"15m":["in_15_minute"],
    "30m":["in_30_minute"],"45m":["in_45_minute"],"1h":["in_1_hour"],"2h":["in_2_hour"],
    "3h":["in_3_hour"],"4h":["in_4_hour"],"1D":["in_daily"],"1W":["in_weekly"],
    "1M":["in_monthly"],"3M":["in_3_monthly","in_3_month"],
    "6M":["in_6_monthly","in_6_month"],"12M":["in_12_monthly","in_12_month"],
}
INTERVALS = {}
for lbl, cands in _CANDIDATES.items():
    for a in cands:
        if hasattr(Interval, a):
            INTERVALS[lbl] = getattr(Interval, a)
            break

DAILY_OR_HIGHER = {"1D","1W","1M","3M","6M","12M"}
BACKFILL = {k for k in INTERVALS if k in DAILY_OR_HIGHER}
INCREMENTAL = {k for k in INTERVALS if k not in DAILY_OR_HIGHER}
N_BARS_BACKFILL, N_BARS_INCREMENTAL = 5000, 500
MAX_RETRIES, RETRY_DELAY, REQ_SLEEP = 3, 10, 0.3

def fetch_one(tv, symbol, interval_name, n_bars):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            df = tv.get_hist(symbol=symbol, exchange="BINANCE",
                             interval=INTERVALS[interval_name], n_bars=n_bars)
            if df is not None and not df.empty:
                df = df.reset_index()
                ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
                df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
                keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
                return df[keep].sort_values("timestamp").reset_index(drop=True)
            return pd.DataFrame()
        except Exception as e:
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY)
    return pd.DataFrame()

def main():
    tv = TvDatafeed()
    total = 0
    for symbol in SHARD_SYMBOLS:
        for interval_name in INTERVALS:
            time.sleep(REQ_SLEEP)
            if interval_name in BACKFILL:
                out = PRICE_DIR / f"{symbol}_{interval_name}.cpk"
                if out.exists():
                    mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                    if mtime.date() == datetime.now(timezone.utc).date():
                        continue
                df = fetch_one(tv, symbol, interval_name, N_BARS_BACKFILL)
                if not df.empty:
                    save_df_as_cpk(df, out)
                    total += len(df)
            elif interval_name in INCREMENTAL:
                df = fetch_one(tv, symbol, interval_name, N_BARS_INCREMENTAL)
                if not df.empty:
                    total += append_df_to_monthly_cpk(df, PRICE_DIR, symbol, interval_name)
    print(f"\n📊 Total price rows: {total}")
    sys.exit(0)

if __name__ == "__main__":
    main()
