#!/usr/bin/env python3
"""compute_dominance.py — دامیننس محاسبه‌شده برای همه ارزهای CoinGecko
dominance = (price * circulating_supply) / total_market_cap * 100
"""
import time
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

CG_DIR = Path("data/coingecko_mcap")
DOM_DIR = Path("data/dominance_computed")
CG_DIR.mkdir(parents=True, exist_ok=True)
DOM_DIR.mkdir(parents=True, exist_ok=True)

CG_BASE = "https://api.coingecko.com/api/v3"


def fetch_all_coins_list():
    """همه ارزهای CoinGecko (تا ۱۰۰۰۰) با id، symbol، circulating_supply"""
    coins = []
    for page in range(1, 41):  # 40 صفحه × 250 = 10000
        try:
            r = requests.get(f"{CG_BASE}/coins/markets",
                             params={"vs_currency": "usd", "per_page": 250, "page": page,
                                     "order": "market_cap_desc"},
                             timeout=30)
            if r.status_code == 429:
                time.sleep(60); continue
            r.raise_for_status()
            data = r.json()
            if not data: break
            coins.extend(data)
            print(f"  page {page}: {len(data)} coins (total {len(coins)})")
        except Exception as e:
            print(f"  ❌ page {page}: {e}"); break
        time.sleep(3)
    return coins


def fetch_coin_mcap_history(coin_id):
    """تاریخچه مارکت‌کپ یک ارز از CoinGecko"""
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
    except Exception as e:
        return pd.DataFrame()


def main():
    print("📥 Fetching all coins list from CoinGecko")
    coins = fetch_all_coins_list()
    print(f"✅ Total coins: {len(coins)}")

    # ذخیره لیست
    symbols = {}
    for c in coins:
        sym = c["symbol"].upper()
        if sym not in symbols:
            symbols[sym] = {"id": c["id"], "supply": c.get("circulating_supply")}
    Path("data/cg_symbols.txt").write_text(
        "\n".join(f"{s},{v['id']}" for s, v in symbols.items()), encoding="utf-8")
    print(f"💾 {len(symbols)} unique symbols saved")

    # TOTAL از TV
    total_path = Path("data/tv/TOTAL_1D.cpk")
    if not total_path.exists():
        print("❌ TOTAL_1D.cpk not found. Run update-hourly first.")
        return
    total_df = load_cpk_as_df(total_path)[["timestamp", "close"]].rename(columns={"close": "total_mcap"})
    print(f"📊 TOTAL: {len(total_df)} days from {datetime.fromtimestamp(total_df['timestamp'].min()/1000, tz=timezone.utc).date()}")

    # برای هر ارز، مارکت‌کپ تاریخچه و محاسبه دامیننس
    computed = 0
    for i, (sym, info) in enumerate(symbols.items(), 1):
        if i % 100 == 0:
            print(f"  [{i}/{len(symbols)}] {sym}")
        out = DOM_DIR / f"{sym}_1D.cpk"
        if out.exists():
            # فقط اگر امروز به‌روزرسانی شده، رد شو
            mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
            if mtime.date() == datetime.now(timezone.utc).date():
                continue
        mcap_df = fetch_coin_mcap_history(info["id"])
        if mcap_df.empty:
            time.sleep(2); continue
        # merge با TOTAL روی نزدیک‌ترین timestamp
        mcap_df["date"] = pd.to_datetime(mcap_df["timestamp"], unit="ms").dt.date
        total_df["date"] = pd.to_datetime(total_df["timestamp"], unit="ms").dt.date
        merged = pd.merge(mcap_df, total_df[["date", "total_mcap"]], on="date", how="inner")
        if merged.empty:
            time.sleep(2); continue
        merged["dominance_pct"] = merged["market_cap"] / merged["total_mcap"] * 100
        result = merged[["timestamp", "dominance_pct"]].rename(columns={"dominance_pct": "close"})
        # CPK فقط OHLC می‌خواهد، پس open=high=low=close
        result["open"] = result["close"]
        result["high"] = result["close"]
        result["low"] = result["close"]
        result["volume"] = 0.0
        save_df_as_cpk(result, out)
        computed += 1
        time.sleep(2.5)  # CoinGecko rate limit
    print(f"\n✅ Computed: {computed} dominance files in {DOM_DIR}")


if __name__ == "__main__":
    main()
