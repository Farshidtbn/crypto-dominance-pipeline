#!/usr/bin/env python3
"""fetch_tv_dominance.py — MODE=daily|intraday، timeout=failed، retry tracking"""
import os, sys, time, signal
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
from tvDatafeed import TvDatafeed, Interval
from cpk_utils import save_df_as_cpk, append_df_to_monthly_cpk

TV_DIR = Path("data/tv")
TV_DIR.mkdir(parents=True, exist_ok=True)
SYMBOLS_FILE = Path("data/tv_symbols.txt")

MODE = os.environ.get("MODE", "daily")
IS_BACKFILL = os.environ.get("BACKFILL_MODE", "0") == "1"
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))

FAILED_FILE = Path(f"data/tv_failed_{MODE}.txt")
BACKFILL_DONE_FILE = Path(f"data/.backfill_{MODE}_done")

if IS_BACKFILL and BACKFILL_DONE_FILE.exists():
    print(f"✅ {MODE} backfill already done → incremental")
    IS_BACKFILL = False

if not SYMBOLS_FILE.exists():
    print(f"❌ {SYMBOLS_FILE} missing"); sys.exit(1)
ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text().splitlines() if l.strip()]
print(f"📂 {len(ALL_SYMBOLS)} symbols")

SYMBOLS = [s for i, s in enumerate(ALL_SYMBOLS) if SHARD_INDEX < 0 or i % SHARD_TOTAL == SHARD_INDEX]
print(f"🔀 Shard {SHARD_INDEX}/{SHARD_TOTAL}: {len(SYMBOLS)} | mode={MODE} | backfill={IS_BACKFILL}")

_CANDIDATES = {
    "1m":["in_1_minute"],"5m":["in_5_minute"],"15m":["in_15_minute"],
    "30m":["in_30_minute"],"1h":["in_1_hour"],"4h":["in_4_hour"],
    "1D":["in_daily"],"1W":["in_weekly"],"1M":["in_monthly"],
}

if MODE == "daily":
    TF_LABELS = ["1D", "1W", "1M"]
    N_BARS = 5000
else:
    TF_LABELS = ["1m", "5m", "15m", "30m", "1h", "4h"]
    N_BARS = 500

INTERVALS = {}
for lbl in TF_LABELS:
    for a in _CANDIDATES[lbl]:
        if hasattr(Interval, a):
            INTERVALS[lbl] = getattr(Interval, a)
            break
print(f"📋 Timeframes: {list(INTERVALS.keys())}")


def load_failed():
    if not FAILED_FILE.exists(): return []
    return [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()]

def save_failed(items):
    FAILED_FILE.parent.mkdir(parents=True, exist_ok=True)
    FAILED_FILE.write_text("\n".join(sorted(set(items))))


class FetchTimeout(Exception): pass
def _timeout(sig, frame): raise FetchTimeout()

def parse_ts(series):
    if pd.api.types.is_datetime64_any_dtype(series):
        return series.astype("int64") // 10**6
    if pd.api.types.is_integer_dtype(series):
        m = int(abs(series.max()))
        if m > 1e17: return (series // 10**6).astype("int64")
        if m > 1e14: return (series // 10**3).astype("int64")
        if m > 1e11: return series.astype("int64")
        return (series * 1000).astype("int64")
    return pd.to_datetime(series).astype("int64") // 10**6

def make_tv():
    user = os.environ.get("TV_USERNAME", "").strip()
    pwd = os.environ.get("TV_PASSWORD", "").strip()
    if user and pwd:
        try:
            print(f"🔐 Login as '{user}'")
            tv = TvDatafeed(username=user, password=pwd)
            t = tv.get_hist(symbol="BTC.D", exchange="CRYPTOCAP", interval=Interval.in_daily, n_bars=10)
            if t is not None and not t.empty:
                print("✅ Login OK"); return tv, True
        except Exception as e:
            print(f"⚠️ Login failed: {e}")
    print("ℹ️ Anonymous")
    return TvDatafeed(), False


def fetch_one(tv, sym, tf, n_bars, auth):
    attempts = 2 if auth else 1
    for attempt in range(1, attempts + 1):
        try:
            signal.signal(signal.SIGALRM, _timeout)
            signal.alarm(45)
            try:
                df = tv.get_hist(symbol=sym, exchange="CRYPTOCAP", interval=INTERVALS[tf], n_bars=n_bars)
            finally:
                signal.alarm(0)
            if df is None or df.empty:
                return "empty", pd.DataFrame()
            df = df.reset_index()
            ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
            df["timestamp"] = parse_ts(df[ts_col])
            if df["timestamp"].max() < 1420070400000:  # pre-2015 = corrupted
                print(f"  ⚠️ {sym}@{tf}: bad timestamp")
                return "failed", pd.DataFrame()
            keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
            return "ok", df[keep].sort_values("timestamp").reset_index(drop=True)
        except FetchTimeout:
            print(f"  ⏱️ {sym}@{tf}: timeout")
            if attempt < attempts: time.sleep(3)
        except Exception as e:
            if attempt < attempts: time.sleep(3)
    return "failed", pd.DataFrame()


def main():
    tv, auth = make_tv()
    print(f"🔧 mode={MODE} backfill={IS_BACKFILL} auth={auth}")
    
    stats = {"ok":0, "empty":0, "failed":0, "skip":0}
    new_failed = []
    
    # Retry previous failures
    prev = load_failed()
    if prev:
        print(f"♻️ Retrying {len(prev)} failures")
        still = []
        for item in prev:
            parts = item.split("|")
            if len(parts) != 2: continue
            sym, tf = parts
            if tf not in INTERVALS: continue
            st, df = fetch_one(tv, sym, tf, N_BARS, auth)
            if st == "ok":
                out = TV_DIR / f"{sym}_{tf}.cpk"
                if tf in ("1D","1W","1M"): save_df_as_cpk(df, out)
                else: append_df_to_monthly_cpk(df, TV_DIR, sym, tf)
            elif st == "failed":
                still.append(item)
        save_failed(still)
    
    # Main loop
    today = datetime.now(timezone.utc).date()
    for i, sym in enumerate(SYMBOLS, 1):
        if i % 10 == 0:
            print(f"[{i}/{len(SYMBOLS)}] ok={stats['ok']} fail={stats['failed']}")
        for tf in INTERVALS:
            time.sleep(0.3)
            if tf in ("1D","1W","1M"):
                out = TV_DIR / f"{sym}_{tf}.cpk"
                if out.exists() and not IS_BACKFILL:
                    mt = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                    if mt.date() == today:
                        stats["skip"] += 1; continue
            st, df = fetch_one(tv, sym, tf, N_BARS, auth)
            stats[st] += 1
            if st == "ok":
                if tf in ("1D","1W","1M"): save_df_as_cpk(df, TV_DIR / f"{sym}_{tf}.cpk")
                else: append_df_to_monthly_cpk(df, TV_DIR, sym, tf)
            elif st == "failed":
                new_failed.append(f"{sym}|{tf}")
    
    save_failed(load_failed() + new_failed)
    print(f"\n📊 {stats}")
    print(f"📋 Failed: {len(load_failed())}")
    
    if IS_BACKFILL and stats["ok"] > 20:
        BACKFILL_DONE_FILE.write_text(datetime.now(timezone.utc).isoformat())
        print(f"✅ {MODE} backfill DONE")
    
    sys.exit(0)

if __name__ == "__main__":
    main()
