#!/usr/bin/env python3
"""fetch_tv_dominance.py — TV dominance با state check برای اتوماسیون کامل"""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from tvDatafeed import TvDatafeed, Interval
from cpk_utils import save_df_as_cpk, append_df_to_monthly_cpk

TV_DIR = Path("data/tv")
TV_DIR.mkdir(parents=True, exist_ok=True)
SYMBOLS_FILE = Path("data/tv_symbols.txt")
FAILED_FILE = Path("data/tv_failed_items.txt")
BACKFILL_DONE_FILE = Path("data/.backfill_dominance_done")

def load_failed():
    return [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()] if FAILED_FILE.exists() else []

def save_failed(items):
    FAILED_FILE.parent.mkdir(parents=True, exist_ok=True)
    FAILED_FILE.write_text("\n".join(sorted(set(items))))

def fetch_symbols_from_screener():
    url = "https://scanner.tradingview.com/global/scan"
    payload = {
        "filter": [{"left": "exchange", "operation": "equal", "right": "CRYPTOCAP"}],
        "options": {"lang": "en"}, "markets": ["crypto"],
        "columns": ["name"], "sort": {"sortBy": "name", "sortOrder": "asc"},
        "range": [0, 5000],
    }
    try:
        r = requests.post(url, json=payload, timeout=60); r.raise_for_status()
        return [row["s"].split(":", 1)[1] for row in r.json().get("data", []) if ":" in row["s"]]
    except Exception as e:
        print(f"❌ Screener: {e}"); return []

FALLBACK = ["BTC.D","ETH.D","USDT.D","USDC.D","TOTAL","TOTAL2","TOTAL3","BNB.D","SOL.D","XRP.D"]

if SYMBOLS_FILE.exists():
    ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
    print(f"📂 Loaded {len(ALL_SYMBOLS)} symbols")
else:
    fresh = fetch_symbols_from_screener()
    if len(fresh) >= len(FALLBACK):
        ALL_SYMBOLS = fresh
        SYMBOLS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SYMBOLS_FILE.write_text("\n".join(fresh), encoding="utf-8")
    else:
        ALL_SYMBOLS = FALLBACK
    print(f"📋 {len(ALL_SYMBOLS)} symbols")

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
if SHARD_INDEX >= 0:
    DOMINANCE_SYMBOLS = [s for i, s in enumerate(ALL_SYMBOLS) if i % SHARD_TOTAL == SHARD_INDEX]
    print(f"🔀 Shard {SHARD_INDEX+1}/{SHARD_TOTAL}: {len(DOMINANCE_SYMBOLS)}")
else:
    DOMINANCE_SYMBOLS = ALL_SYMBOLS

_CANDIDATES = {
    "1m":["in_1_minute"],"5m":["in_5_minute"],"15m":["in_15_minute"],
    "30m":["in_30_minute"],"1h":["in_1_hour"],"4h":["in_4_hour"],
    "1D":["in_daily"],"1W":["in_weekly"],"1M":["in_monthly"],
}
INTERVALS = {}
for lbl, cands in _CANDIDATES.items():
    for a in cands:
        if hasattr(Interval, a):
            INTERVALS[lbl] = getattr(Interval, a)
            break
print(f"📋 Timeframes: {list(INTERVALS.keys())}")

DAILY_OR_HIGHER = {"1D","1W","1M"}
BACKFILL_INTERVALS = {k for k in INTERVALS if k in DAILY_OR_HIGHER}
INCREMENTAL_INTERVALS = {k for k in INTERVALS if k not in DAILY_OR_HIGHER}
N_BARS_BACKFILL = 5000
N_BARS_INCREMENTAL = 500

# حالت backfill: اگر BACKFILL_MODE=1 و فایل done وجود ندارد
_requested_backfill = os.environ.get("BACKFILL_MODE", "0") == "1"
IS_BACKFILL = _requested_backfill and not BACKFILL_DONE_FILE.exists()
if _requested_backfill and BACKFILL_DONE_FILE.exists():
    print("✅ Backfill already done → switching to incremental")
print(f"🔧 Mode: {'BACKFILL' if IS_BACKFILL else 'INCREMENTAL'}")

def fetch_one(tv, symbol, interval_name, n_bars):
    for attempt in range(1, 3):
        try:
            df = tv.get_hist(symbol=symbol, exchange="CRYPTOCAP",
                             interval=INTERVALS[interval_name], n_bars=n_bars)
            if df is not None and not df.empty:
                df = df.reset_index()
                ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
                df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
                keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
                return "ok", df[keep].sort_values("timestamp").reset_index(drop=True)
            return "empty", pd.DataFrame()
        except Exception as e:
            if attempt < 2: time.sleep(3)
    return "failed", pd.DataFrame()

def main():
    tv = TvDatafeed()
    new_failures = []
    stats = {"ok": 0, "empty": 0, "failed": 0, "skip": 0}
    today_utc = datetime.now(timezone.utc).date()

    # Retry failedهای قبلی
    prev_failed = load_failed()
    if prev_failed:
        print(f"♻️ Retrying {len(prev_failed)} failures")
        still = []
        for item in prev_failed:
            parts = item.split("|")
            if len(parts) != 2: continue
            sym, tf = parts
            if tf not in INTERVALS: continue
            n_bars = N_BARS_BACKFILL if tf in BACKFILL_INTERVALS else N_BARS_INCREMENTAL
            status, df = fetch_one(tv, sym, tf, n_bars)
            if status == "ok":
                out = TV_DIR / f"{sym}_{tf}.cpk"
                if tf in BACKFILL_INTERVALS: save_df_as_cpk(df, out)
                else: append_df_to_monthly_cpk(df, TV_DIR, sym, tf)
            elif status == "failed":
                still.append(item)
        save_failed(still)

    # پردازش اصلی
    for symbol in DOMINANCE_SYMBOLS:
        for interval_name in INTERVALS:
            time.sleep(0.2)
            if interval_name in BACKFILL_INTERVALS:
                out = TV_DIR / f"{symbol}_{interval_name}.cpk"
                if out.exists() and not IS_BACKFILL:
                    mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                    if mtime.date() == today_utc:
                        stats["skip"] += 1
                        continue
                n_bars = N_BARS_BACKFILL
            else:
                n_bars = N_BARS_INCREMENTAL

            status, df = fetch_one(tv, symbol, interval_name, n_bars)
            stats[status] += 1
            if status == "ok":
                if interval_name in BACKFILL_INTERVALS:
                    save_df_as_cpk(df, TV_DIR / f"{symbol}_{interval_name}.cpk")
                else:
                    append_df_to_monthly_cpk(df, TV_DIR, symbol, interval_name)
            elif status == "failed":
                new_failures.append(f"{symbol}|{interval_name}")

    existing = load_failed()
    save_failed(existing + new_failures)
    print(f"\n📊 Stats: {stats}")
    print(f"📋 Total failed: {len(load_failed())}")

    # علامت backfill done
    if IS_BACKFILL:
        BACKFILL_DONE_FILE.write_text(datetime.now(timezone.utc).isoformat())
        print("✅ Backfill DONE - future runs will be incremental")

    sys.exit(0)

if __name__ == "__main__":
    main()
