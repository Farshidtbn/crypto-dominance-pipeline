#!/usr/bin/env python3
"""Binance - all pairs, all timeframes, from 2017. No login, no ban."""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

DIR = Path("data/binance")
DIR.mkdir(parents=True, exist_ok=True)
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
START_MS = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
TIMEFRAMES = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m",
              "1h":"1h","4h":"4h","1D":"1d","1W":"1w","1M":"1M"}


def get_pairs():
    try:
        r = requests.get("https://api.binance.com/api/v3/exchangeInfo", timeout=60)
        r.raise_for_status()
        return [(s["symbol"], s["quoteAsset"]) for s in r.json()["symbols"]
                if s["status"] == "TRADING" and s.get("isSpotTradingAllowed", True)]
    except Exception as e:
        print(f"❌ {e}"); return []


def fetch(sym, interval, start):
    rows, cur = [], start
    while True:
        try:
            r = requests.get("https://api.binance.com/api/v3/klines",
                             params={"symbol": sym, "interval": interval,
                                     "startTime": cur, "limit": 1000},
                             timeout=30)
            if r.status_code == 429: time.sleep(60); continue
            if r.status_code in (400, 451): return pd.DataFrame()
            r.raise_for_status()
            data = r.json()
            if not data: break
            rows.extend(data)
            cur = data[-1][6] + 1
            if len(data) < 1000: break
            time.sleep(0.08)
        except Exception:
            return pd.DataFrame()
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","ct","qv","t","tbb","tbq","ig"])
    df["timestamp"] = df["timestamp"].astype("int64")
    for c in ["open","high","low","close","volume"]:
        df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]]


def main():
    pairs = get_pairs()
    if SHARD_INDEX >= 0:
        pairs = [p for i, p in enumerate(pairs) if i % SHARD_TOTAL == SHARD_INDEX]
    print(f"Pairs: {len(pairs)}")
    today = datetime.now(timezone.utc).date()
    for i, (sym, quote) in enumerate(pairs, 1):
        if i % 20 == 0: print(f"[{i}/{len(pairs)}] {sym}")
        for label, interval in TIMEFRAMES.items():
            out = DIR / f"{sym}_{label}.cpk"
            if out.exists():
                mt = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                if mt.date() == today: continue
                try:
                    old = load_cpk_as_df(out)
                    last = int(old["timestamp"].max())
                    new = fetch(sym, interval, last + 1)
                    if not new.empty:
                        m = pd.concat([old, new]).drop_duplicates("timestamp", keep="last").sort_values("timestamp")
                        save_df_as_cpk(m, out)
                except Exception:
                    pass
            else:
                df = fetch(sym, interval, START_MS)
                if not df.empty:
                    save_df_as_cpk(df, out)
            time.sleep(0.2)


if __name__ == "__main__":
    main()
