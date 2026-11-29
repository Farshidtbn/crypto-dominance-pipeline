#!/usr/bin/env python3
"""fetch_all_exchanges.py — همه صرافی‌ها، همه تایم‌فریم‌ها، از 2020"""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

DATA_DIR = Path("data/exchanges")
DATA_DIR.mkdir(parents=True, exist_ok=True)
START_MS = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)

TIMEFRAMES = {
    "1m": 60_000, "5m": 300_000, "15m": 900_000,
    "1h": 3_600_000, "4h": 14_400_000, "1D": 86_400_000,
}


# ---------------- BINANCE ----------------
def binance_pairs():
    try:
        r = requests.get("https://api.binance.com/api/v3/exchangeInfo", timeout=60)
        r.raise_for_status()
        return [(s["symbol"], s["baseAsset"], s["quoteAsset"]) for s in r.json()["symbols"]
                if s["quoteAsset"] in {"USDT","BTC","ETH","BNB","FDUSD"} and s["status"] == "TRADING"]
    except Exception as e:
        print(f"❌ Binance pairs: {e}")
        return []

def binance_fetch(symbol, tf, start):
    rows, cur = [], start
    while True:
        try:
            r = requests.get("https://api.binance.com/api/v3/klines",
                             params={"symbol": symbol, "interval": tf, "startTime": cur, "limit": 1000},
                             timeout=30)
            if r.status_code == 429:
                time.sleep(60); continue
            if r.status_code in (400, 451): return pd.DataFrame()
            r.raise_for_status()
            data = r.json()
            if not data: break
            rows.extend(data)
            cur = data[-1][6] + 1
            if len(data) < 1000: break
            time.sleep(0.08)
        except Exception as e:
            print(f"  ❌ {symbol}@{tf}: {e}"); return pd.DataFrame()
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume",
                                     "ct","qv","t","tbb","tbq","ig"])
    df["timestamp"] = df["timestamp"].astype("int64")
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]]


# ---------------- OKX ----------------
def okx_pairs():
    try:
        r = requests.get("https://www.okx.com/api/v5/public/instruments",
                         params={"instType": "SPOT"}, timeout=60)
        r.raise_for_status()
        return [(i["instId"], i["baseCcy"], i["quoteCcy"]) for i in r.json()["data"]
                if i["quoteCcy"] in {"USDT","BTC","ETH","USDC"} and i["state"] == "live"]
    except Exception as e:
        print(f"❌ OKX pairs: {e}"); return []

def okx_fetch(symbol, tf, start):
    # OKX: 1m,3m,5m,15m,30m,1H,4H,1D
    tf_map = {"1m":"1m","5m":"5m","15m":"15m","1h":"1H","4h":"4H","1D":"1Dutc"}
    bar = tf_map.get(tf)
    if not bar: return pd.DataFrame()
    rows, after = [], None
    while True:
        params = {"instId": symbol, "bar": bar, "limit": 300}
        if after: params["after"] = after
        try:
            r = requests.get("https://www.okx.com/api/v5/market/history-candles", params=params, timeout=30)
            if r.status_code == 429: time.sleep(60); continue
            r.raise_for_status()
            data = r.json().get("data", [])
            if not data: break
            rows.extend(data)
            oldest = int(data[-1][0])
            if oldest <= start: break
            after = str(oldest)
            time.sleep(0.1)
        except Exception as e:
            print(f"  ❌ {symbol}@{tf}: {e}"); break
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["ts","open","high","low","close","vol","volCcy","volCcyQuote","confirm"])
    df["timestamp"] = df["ts"].astype("int64")
    df = df[df["timestamp"] >= start]
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]].sort_values("timestamp").reset_index(drop=True)


# ---------------- BYBIT ----------------
def bybit_pairs():
    try:
        r = requests.get("https://api.bybit.com/v5/market/instruments-info",
                         params={"category": "spot", "limit": 1000}, timeout=60)
        r.raise_for_status()
        return [(i["symbol"], i["baseCoin"], i["quoteCoin"]) for i in r.json()["result"]["list"]
                if i["quoteCoin"] in {"USDT","BTC","ETH","USDC"}]
    except Exception as e:
        print(f"❌ Bybit pairs: {e}"); return []

def bybit_fetch(symbol, tf, start):
    tf_map = {"1m":"1","5m":"5","15m":"15","1h":"60","4h":"240","1D":"D"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    rows, end = [], None
    while True:
        params = {"category":"spot","symbol":symbol,"interval":interval,"limit":1000}
        if end: params["end"] = end
        try:
            r = requests.get("https://api.bybit.com/v5/market/kline", params=params, timeout=30)
            if r.status_code == 429: time.sleep(60); continue
            r.raise_for_status()
            data = r.json()["result"]["list"]
            if not data: break
            rows.extend(data)
            oldest = int(data[-1][0])
            if oldest <= start: break
            end = str(oldest - 1)
            time.sleep(0.1)
        except Exception as e:
            print(f"  ❌ {symbol}@{tf}: {e}"); break
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","turnover"])
    df["timestamp"] = df["timestamp"].astype("int64")
    df = df[df["timestamp"] >= start]
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]].sort_values("timestamp").reset_index(drop=True)


# ---------------- DISPATCH ----------------
EXCHANGES = {
    "BINANCE": (binance_pairs, binance_fetch),
    "OKX":     (okx_pairs,     okx_fetch),
    "BYBIT":   (bybit_pairs,   bybit_fetch),
}

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))

def main():
    for ex_name, (pair_fn, fetch_fn) in EXCHANGES.items():
        pairs = pair_fn()
        if not pairs: continue
        if SHARD_INDEX >= 0:
            pairs = [p for i, p in enumerate(pairs) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"\n🎯 {ex_name}: {len(pairs)} pairs (shard {SHARD_INDEX}/{SHARD_TOTAL})")
        ex_dir = DATA_DIR / ex_name
        ex_dir.mkdir(parents=True, exist_ok=True)
        for i, (sym, base, quote) in enumerate(pairs, 1):
            if i % 50 == 0: print(f"  [{i}/{len(pairs)}]")
            for tf_label in TIMEFRAMES:
                out = ex_dir / f"{sym}_{tf_label}.cpk"
                if out.exists():
                    try:
                        mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                        if mtime.date() == datetime.now(timezone.utc).date(): continue
                        old = load_cpk_as_df(out)
                        last = int(old["timestamp"].max())
                        new = fetch_fn(sym, tf_label, last + 1)
                        if not new.empty:
                            m = pd.concat([old, new], ignore_index=True).drop_duplicates("timestamp", keep="last").sort_values("timestamp")
                            save_df_as_cpk(m, out)
                    except Exception as e:
                        print(f"  ❌ inc {sym}@{tf_label}: {e}")
                else:
                    df = fetch_fn(sym, tf_label, START_MS)
                    if not df.empty:
                        save_df_as_cpk(df, out)
                        print(f"  ✅ {sym}@{tf_label}: {len(df)}")
                    time.sleep(0.15)

if __name__ == "__main__":
    main()
