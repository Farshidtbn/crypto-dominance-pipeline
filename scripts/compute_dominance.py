#!/usr/bin/env python3
"""compute_dominance.py — CoinGecko dominance با shard موازی"""
import os, time, sys
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

CG_DIR = Path("data/coingecko_mcap")
DOM_DIR = Path("data/dominance_computed")
DOM_DIR.mkdir(parents=True, exist_ok=True)
CG_DIR.mkdir(parents=True, exist_ok=True)

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))

CG_BASE = "https://api.coingecko.com/api/v3"

def fetch_all_coins():
    coins = []
    for page in range(1, 41):
        try:
            r = requests.get(f"{CG_BASE}/coins/markets",
                             params={"vs_currency": "usd", "per_page": 250, "page": page,
                                     "order": "market_cap_desc"}, timeout=30)
            if r.status_code == 429:
                time.sleep(60); continue
            r.raise_for_status()
            data = r.json()
            if not data: break
            coins.extend(data)
        except Exception as e:
            print(f"page {page}: {e}"); break
        time.sleep(3)
    return coins

def fetch_mcap_history(coin_id):
    try:
        r = requests.get(f"{CG_BASE}/coins/{coin_id}/market_chart",
                         params={"vs_currency": "usd", "days": "max", "interval": "daily"},
                         timeout=60)
        if r.status_code == 429:
            time.sleep(60)
            r = requests.get(f"{CG_BASE}/coins/{coin_id}/market_chart",
                             params={"vs_currency": "usd", "days": "max", "interval": "daily"},
                             timeout=60)
        r.raise_for_status()
        data = r.json().get("market_caps", [])
        if not data: return pd.DataFrame()
        df = pd.DataFrame(data, columns=["timestamp", "market_cap"])
        df["timestamp"] = df["timestamp"].astype("int64")
        return df
    except Exception:
        return pd.DataFrame()

def main():
    total_path = Path("data/tv/TOTAL_1D.cpk")
    if not total_path.exists():
        print("❌ TOTAL_1D.cpk missing. Run backfill first."); sys.exit(1)
    total_df = load_cpk_as_df(total_path)[["timestamp", "close"]].rename(columns={"close": "total_mcap"})
    total_df["date"] = pd.to_datetime(total_df["timestamp"], unit="ms").dt.date

    coins = fetch_all_coins()
    print(f"✅ {len(coins)} coins from CoinGecko")

    # unique symbols
    symbols = {}
    for c in coins:
        sym = c["symbol"].upper()
        if sym not in symbols:
            symbols[sym] = {"id": c["id"]}

    # shard filter
    items = list(symbols.items())
    if SHARD_INDEX >= 0:
        items = [x for i, x in enumerate(items) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"🔀 Shard {SHARD_INDEX+1}/{SHARD_TOTAL}: {len(items)}")

    computed = 0
    today_utc = datetime.now(timezone.utc).date()
    for i, (sym, info) in enumerate(items, 1):
        if i % 100 == 0:
            print(f"[{i}/{len(items)}] {sym}")
        out = DOM_DIR / f"{sym}_1D.cpk"
        if out.exists():
            mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
            if mtime.date() == today_utc:
                continue
        mcap = fetch_mcap_history(info["id"])
        if mcap.empty:
            time.sleep(2); continue
        mcap["date"] = pd.to_datetime(mcap["timestamp"], unit="ms").dt.date
        merged = pd.merge(mcap, total_df[["date", "total_mcap"]], on="date", how="inner")
        if merged.empty:
            time.sleep(2); continue
        merged["dominance_pct"] = merged["market_cap"] / merged["total_mcap"] * 100
        result = merged[["timestamp", "dominance_pct"]].rename(columns={"dominance_pct": "close"})
        result["open"] = result["close"]
        result["high"] = result["close"]
        result["low"] = result["close"]
        result["volume"] = 0.0
        save_df_as_cpk(result, out)
        computed += 1
        time.sleep(2.5)

    print(f"\n✅ Computed: {computed} files")

if __name__ == "__main__":
    main()
