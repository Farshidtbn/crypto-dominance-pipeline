#!/usr/bin/env python3
"""Binance - all pairs, all timeframes, with retry and failed tracking"""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

DIR = Path("data/binance")
DIR.mkdir(parents=True, exist_ok=True)
FAILED = DIR / "failed.txt"
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
START_MS = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
TIMEFRAMES = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m",
              "1h":"1h","4h":"4h","1D":"1d","1W":"1w","1M":"1M"}

def load_failed():
    if not FAILED.exists(): return []
    return [l.strip() for l in FAILED.read_text().splitlines() if l.strip()]

def save_failed(items):
    FAILED.write_text("\n".join(sorted(set(items))))

def get_pairs():
    for attempt in range(1, 4):
        try:
            r = requests.get("https://api.binance.com/api/v3/exchangeInfo", timeout=60)
            r.raise_for_status()
            return [(s["symbol"], s["quoteAsset"]) for s in r.json()["symbols"]
                    if s["status"] == "TRADING" and s.get("isSpotTradingAllowed", True)]
        except Exception as e:
            print(f"pairs attempt {attempt}: {e}")
            time.sleep(30)
    return []

def fetch(sym, interval, start, max_retries=3):
    for attempt in range(1, max_retries + 1):
        try:
            rows, cur = [], start
            while True:
                r = requests.get("https://api.binance.com/api/v3/klines",
                                 params={"symbol": sym, "interval": interval,
                                         "startTime": cur, "limit": 1000},
                                 timeout=30)
                if r.status_code == 429:
                    time.sleep(60); continue
                if r.status_code in (400, 451):
                    return "not_found", None
                r.raise_for_status()
                data = r.json()
                if not data: break
                rows.extend(data)
                cur = data[-1][6] + 1
                if len(data) < 1000: break
                time.sleep(0.08)
            if not rows: return "empty", None
            df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","ct","qv","t","tbb","tbq","ig"])
            df["timestamp"] = df["timestamp"].astype("int64")
            for c in ["open","high","low","close","volume"]:
                df[c] = df[c].astype(float)
            return "ok", df[["timestamp","open","high","low","close","volume"]]
        except Exception as e:
            if attempt < max_retries:
                time.sleep(15 * attempt)
    return "failed", None

def main():
    # اول failedها
    prev_failed = load_failed()
    if prev_failed:
        print(f"♻️ Retrying {len(prev_failed)} failed pairs")
    
    pairs = get_pairs()
    if not pairs:
        print("❌ No pairs"); sys.exit(1)
    
    # اولویت به failedها
    failed_set = set(prev_failed)
    pairs.sort(key=lambda p: (0 if p[0] in failed_set else 1))
    
    if SHARD_INDEX >= 0:
        pairs = [p for i, p in enumerate(pairs) if i % SHARD_TOTAL == SHARD_INDEX]
    print(f"Pairs: {len(pairs)} (failed: {len(prev_failed)})")
    
    today = datetime.now(timezone.utc).date()
    new_failed = []
    stats = {"ok": 0, "skip": 0, "not_found": 0, "failed": 0}
    
    for i, (sym, quote) in enumerate(pairs, 1):
        if i % 50 == 0:
            print(f"[{i}/{len(pairs)}] ok={stats['ok']} fail={stats['failed']}")
        for label, interval in TIMEFRAMES.items():
            out = DIR / f"{sym}_{label}.cpk"
            if out.exists():
                mt = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                if mt.date() == today:
                    stats["skip"] += 1; continue
                try:
                    old = load_cpk_as_df(out)
                    last = int(old["timestamp"].max())
                    status, new = fetch(sym, interval, last + 1)
                    if status == "ok" and new is not None and not new.empty:
                        m = pd.concat([old, new]).drop_duplicates("timestamp", keep="last").sort_values("timestamp")
                        save_df_as_cpk(m, out)
                        stats["ok"] += 1
                    elif status == "failed":
                        new_failed.append(f"{sym}|{label}")
                        stats["failed"] += 1
                except Exception:
                    new_failed.append(f"{sym}|{label}")
                    stats["failed"] += 1
            else:
                status, df = fetch(sym, interval, START_MS)
                if status == "ok" and df is not None and not df.empty:
                    save_df_as_cpk(df, out)
                    stats["ok"] += 1
                elif status == "not_found":
                    stats["not_found"] += 1
                elif status == "failed":
                    new_failed.append(f"{sym}|{label}")
                    stats["failed"] += 1
            time.sleep(0.2)
    
    save_failed(load_failed() + new_failed)
    print(f"\n📊 {stats}")
    print(f"📋 Failed: {len(load_failed())}")

if __name__ == "__main__":
    main()
