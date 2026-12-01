#!/usr/bin/env python3
"""fetch_tv_dominance.py — سریع، قاطع، فقط نمادهای واقعی، skip سریع روی خطا"""
import os, sys, time, signal
from pathlib import Path
from datetime import datetime, timezone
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


# لیست نمادها
if not SYMBOLS_FILE.exists():
    print(f"❌ {SYMBOLS_FILE} not found. Create it first.")
    sys.exit(1)
ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
print(f"📂 {len(ALL_SYMBOLS)} symbols from {SYMBOLS_FILE}")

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

_requested_backfill = os.environ.get("BACKFILL_MODE", "0") == "1"
IS_BACKFILL = _requested_backfill and not BACKFILL_DONE_FILE.exists()
print(f"🔧 Mode: {'BACKFILL' if IS_BACKFILL else 'INCREMENTAL'}")


def make_tv_client():
    user = os.environ.get("TV_USERNAME", "").strip()
    pwd = os.environ.get("TV_PASSWORD", "").strip()
    if user and pwd:
        try:
            print(f"🔐 Attempting login as '{user}'...")
            tv = TvDatafeed(username=user, password=pwd)
            test = tv.get_hist(symbol="BTC.D", exchange="CRYPTOCAP",
                              interval=Interval.in_daily, n_bars=10)
            if test is not None and not test.empty:
                print(f"✅ Login OK - BTC.D returned {len(test)} bars")
                return tv, True
            print("⚠️ Login returned empty - fallback to anonymous")
        except Exception as e:
            print(f"⚠️ Login failed: {e} - fallback to anonymous")
    else:
        print("ℹ️ No credentials - anonymous mode")
    try:
        tv = TvDatafeed()
        test = tv.get_hist(symbol="BTC.D", exchange="CRYPTOCAP",
                          interval=Interval.in_daily, n_bars=10)
        if test is not None and not test.empty:
            print(f"✅ Anonymous OK - BTC.D returned {len(test)} bars")
        else:
            print("⚠️ Anonymous returned empty for BTC.D")
        return tv, False
    except Exception as e:
        print(f"❌ Anonymous failed: {e}")
        return TvDatafeed(), False


class TimeoutError(Exception):
    pass

def timeout_handler(signum, frame):
    raise TimeoutError("fetch timeout")

def fetch_one(tv, symbol, interval_name, n_bars, is_logged_in):
    """fetch با timeout 30 ثانیه. بدون retry برای اینکه زود skip شود."""
    max_attempts = 2 if is_logged_in else 1
    for attempt in range(1, max_attempts + 1):
        try:
            # timeout 30 ثانیه
            signal.signal(signal.SIGALRM, timeout_handler)
            signal.alarm(30)
            try:
                df = tv.get_hist(symbol=symbol, exchange="CRYPTOCAP",
                                 interval=INTERVALS[interval_name], n_bars=n_bars)
            finally:
                signal.alarm(0)
            
            if df is not None and not df.empty:
                df = df.reset_index()
                ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
                df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
                keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
                return "ok", df[keep].sort_values("timestamp").reset_index(drop=True)
            return "empty", pd.DataFrame()
        except TimeoutError:
            print(f"  ⏱️ {symbol}@{interval_name}: timeout 30s")
            return "empty", pd.DataFrame()  # timeout = skip، نه failed
        except Exception as e:
            if attempt < max_attempts:
                time.sleep(2)
    return "failed", pd.DataFrame()


def main():
    tv, is_logged_in = make_tv_client()
    print(f"🔧 Auth: {'AUTHENTICATED' if is_logged_in else 'ANONYMOUS'}")

    new_failures = []
    stats = {"ok": 0, "empty": 0, "failed": 0, "skip": 0}
    today_utc = datetime.now(timezone.utc).date()

    for i, symbol in enumerate(DOMINANCE_SYMBOLS, 1):
        if i % 10 == 0:
            elapsed = time.time() - start_time
            print(f"[{i}/{len(DOMINANCE_SYMBOLS)}] {symbol} | elapsed {elapsed/60:.1f}min | ok={stats['ok']}")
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

            status, df = fetch_one(tv, symbol, interval_name, n_bars, is_logged_in)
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
    print(f"📋 Failed: {len(load_failed())}")

    total = stats["ok"] + stats["empty"] + stats["failed"]
    success_rate = stats["ok"] / max(total, 1)
    print(f"📈 Success rate: {success_rate*100:.1f}%")

    if IS_BACKFILL and success_rate > 0.5 and stats["ok"] > 50:
        BACKFILL_DONE_FILE.write_text(datetime.now(timezone.utc).isoformat())
        print("✅ Backfill DONE")
    elif IS_BACKFILL:
        print(f"⚠️ Backfill NOT done (rate {success_rate*100:.1f}%)")

    sys.exit(0)


if __name__ == "__main__":
    start_time = time.time()
    main()
