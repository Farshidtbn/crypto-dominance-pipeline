#!/usr/bin/env python3
"""Fallback قیمت: Binance → OKX → Bybit. فقط برای failedها."""
import os, sys, time
from pathlib import Path
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk

DIR = Path("data/binance")
FAILED = DIR / "failed.txt"
TIMEFRAMES_OKX = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m","1h":"1H","4h":"4H","1D":"1Dutc"}

def load_failed():
    if not FAILED.exists(): return []
    return [l.strip() for l in FAILED.read_text().splitlines() if l.strip()]

def save_failed(items):
    FAILED.write_text("\n".join(sorted(set(items))))

def try_okx(symbol, tf_label):
    if tf_label not in TIMEFRAMES_OKX: return None
    bar = TIMEFRAMES_OKX[tf_label]
    inst_id = symbol.replace("USDT", "-USDT")  # BTCUSDT → BTC-USDT
    try:
        r = requests.get("https://www.okx.com/api/v5/market/history-candles",
                         params={"instId": inst_id, "bar": bar, "limit": 300}, timeout=30)
        if r.status_code != 200: return None
        data = r.json().get("data", [])
        if not data: return None
        rows = []
        for x in data:
            rows.append((int(x[0]), float(x[1]), float(x[2]),
                        float(x[3]), float(x[4]), float(x[5])))
        df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
        return df.sort_values("timestamp").reset_index(drop=True)
    except Exception:
        return None

def main():
    failed = load_failed()
    if not failed: 
        print("No failed items"); return
    print(f"Trying fallback for {len(failed)} items")
    still = []
    recovered = 0
    for item in failed:
        parts = item.split("|")
        if len(parts) != 2: continue
        sym, tf = parts
        df = try_okx(sym, tf)
        if df is not None and not df.empty:
            save_df_as_cpk(df, DIR / f"{sym}_{tf}.cpk")
            recovered += 1
            print(f"  ✅ {sym}@{tf} from OKX")
        else:
            still.append(item)
        time.sleep(0.5)
    save_failed(still)
    print(f"\n📊 Recovered: {recovered}, still failed: {len(still)}")

if __name__ == "__main__":
    main()
