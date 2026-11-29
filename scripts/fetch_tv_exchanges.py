#!/usr/bin/env python3
"""fetch_tv_exchanges.py — صرافی‌های بدون API از طریق TradingView"""
import os, time, sys
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from tvDatafeed import TvDatafeed, Interval
from cpk_utils import save_df_as_cpk, load_cpk_as_df

DATA_DIR = Path("data/exchanges")
DATA_DIR.mkdir(parents=True, exist_ok=True)
FAILED_FILE = DATA_DIR / "tv_exchange_failed.txt"

# صرافی‌های TradingView که API رایگان ندارند
TV_EXCHANGES = [
    "UPBIT", "BITHUMB", "BITFLYER", "COINCHECK", "KORBIT",
    "WAZIRX", "COINDCX", "BITSO", "BITKUB", "GEMINI",
    "BITPANDA", "BITVAVO", "COINONE", "INDODAX", "BTCBOX",
    "LIQUID", "BTCBOX", "COINMATE",
]

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))

_CANDIDATES = {
    "1m": ["in_1_minute"], "5m": ["in_5_minute"], "15m": ["in_15_minute"],
    "30m": ["in_30_minute"], "1h": ["in_1_hour"], "4h": ["in_4_hour"],
    "1D": ["in_daily"], "1W": ["in_weekly"], "1M": ["in_monthly"],
}
INTERVALS = {}
for lbl, cands in _CANDIDATES.items():
    for a in cands:
        if hasattr(Interval, a):
            INTERVALS[lbl] = getattr(Interval, a)
            break

DAILY_OR_HIGHER = {"1D", "1W", "1M"}
N_BARS_BACKFILL = 5000
N_BARS_INCREMENTAL = 500


def load_failed():
    return [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()] if FAILED_FILE.exists() else []

def save_failed(items):
    FAILED_FILE.parent.mkdir(parents=True, exist_ok=True)
    FAILED_FILE.write_text("\n".join(sorted(set(items))))


def fetch_symbols_via_scanner(exchange):
    """گرفتن لیست نمادهای یک صرافی از screener TradingView"""
    url = "https://scanner.tradingview.com/crypto/scan"
    payload = {
        "filter": [{"left": "exchange", "operation": "equal", "right": exchange}],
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
        print(f"  🌐 {exchange}: {len(symbols)} symbols")
        return symbols
    except Exception as e:
        print(f"  ❌ {exchange} scanner: {e}")
        return []


def fetch_one(tv, exchange, symbol, interval_label, n_bars):
    for attempt in range(1, 3):
        try:
            df = tv.get_hist(symbol=symbol, exchange=exchange,
                             interval=INTERVALS[interval_label], n_bars=n_bars)
            if df is None or df.empty:
                return "empty", pd.DataFrame()
            df = df.reset_index()
            ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
            df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
            keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
            return "ok", df[keep].sort_values("timestamp").reset_index(drop=True)
        except Exception as e:
            if attempt < 2:
                time.sleep(3)
    return "failed", pd.DataFrame()


def main():
    tv = TvDatafeed()
    new_failures = []

    for exchange in TV_EXCHANGES:
        symbols = fetch_symbols_via_scanner(exchange)
        if not symbols: continue
        if SHARD_INDEX >= 0:
            symbols = [s for i, s in enumerate(symbols) if i % SHARD_TOTAL == SHARD_INDEX]
        ex_dir = DATA_DIR / exchange
        ex_dir.mkdir(parents=True, exist_ok=True)
        print(f"\n🎯 {exchange}: {len(symbols)} symbols")

        for symbol in symbols:
            safe = symbol.replace("/", "-").replace(":", "-").replace(" ", "_")
            for tf_label in INTERVALS:
                time.sleep(0.3)
                out = ex_dir / f"{safe}_{tf_label}.cpk"
                n_bars = N_BARS_BACKFILL if tf_label in DAILY_OR_HIGHER else N_BARS_INCREMENTAL
                if tf_label in DAILY_OR_HIGHER and out.exists():
                    mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                    if mtime.date() == datetime.now(timezone.utc).date():
                        continue
                status, df = fetch_one(tv, exchange, symbol, tf_label, n_bars)
                if status == "ok":
                    save_df_as_cpk(df, out)
                    print(f"  ✅ {exchange}:{symbol}@{tf_label}: {len(df)}")
                elif status == "failed":
                    new_failures.append(f"{exchange}|{symbol}|{tf_label}")

    existing = load_failed()
    save_failed(existing + new_failures)
    print(f"\n📋 Total failures: {len(load_failed())}")
    sys.exit(0)


if __name__ == "__main__":
    main()
