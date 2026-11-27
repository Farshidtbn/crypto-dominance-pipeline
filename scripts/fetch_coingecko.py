#!/usr/bin/env python3
"""fetch_coingecko.py — مارکت‌کپ تاریخی از CoinGecko (رایگان)"""
import time
from pathlib import Path

import requests
import pandas as pd
from cpk_utils import save_df_as_cpk

CG_DIR = Path("data/coingecko")
CG_DIR.mkdir(parents=True, exist_ok=True)

BASE = "https://api.coingecko.com/api/v3"
HEADERS = {"Accept": "application/json"}

COIN_IDS = {
    "BTC": "bitcoin", "ETH": "ethereum", "USDT": "tether", "USDC": "usd-coin",
    "BNB": "binancecoin", "SOL": "solana", "XRP": "ripple", "ADA": "cardano",
    "DOGE": "dogecoin", "DOT": "polkadot", "LINK": "chainlink",
    "LUNA": "terra-luna", "UST": "terrausd", "MATIC": "matic-network",
}


def fetch_coin_market_chart(coin_id, days="max"):
    url = f"{BASE}/coins/{coin_id}/market_chart"
    params = {"vs_currency": "usd", "days": days, "interval": "daily"}
    r = requests.get(url, headers=HEADERS, params=params, timeout=60)
    if r.status_code == 429:
        print("  ⏳ Rate limit — waiting 60s...")
        time.sleep(60)
        r = requests.get(url, headers=HEADERS, params=params, timeout=60)
    r.raise_for_status()
    mcap = r.json().get("market_caps", [])
    if not mcap:
        return pd.DataFrame()
    df = pd.DataFrame(mcap, columns=["timestamp", "market_cap"])
    df["timestamp"] = df["timestamp"].astype("int64")
    return df


def main():
    print("🦎 CoinGecko fetcher")
    total = 0
    for ticker, coin_id in COIN_IDS.items():
        out_path = CG_DIR / f"{ticker}_MCAP.cpk"
        if out_path.exists():
            mtime = pd.Timestamp(out_path.stat().st_mtime, unit="s")
            if mtime.date() == pd.Timestamp.now().date():
                continue
        try:
            df = fetch_coin_market_chart(coin_id, days="max")
            if not df.empty:
                save_df_as_cpk(df, out_path)
                print(f"  ✅ {ticker} ({coin_id}): {len(df)} rows")
                total += len(df)
        except Exception as e:
            print(f"  ❌ {ticker}: {e}")
        time.sleep(15)
    print(f"\n📊 Total CoinGecko: {total} rows")


if __name__ == "__main__":
    main()
