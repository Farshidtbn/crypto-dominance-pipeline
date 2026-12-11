#!/usr/bin/env python3
"""CoinGecko dominance - all coins, daily, from 2013. No login, no ban."""
import os, time, sys, json
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

CG_DIR = Path("data/cg_mcap")
DOM_DIR = Path("data/dominance_computed")
STATE_DIR = Path("data/cg_state")
for d in (CG_DIR, DOM_DIR, STATE_DIR):
    d.mkdir(parents=True, exist_ok=True)

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
MODE = os.environ.get("CG_MODE", "fetch")  # fetch | aggregate

BASE = "https://api.coingecko.com/api/v3"


def get_coins_list():
    coins = []
    for page in range(1, 11):
        try:
            r = requests.get(f"{BASE}/coins/markets",
                             params={"vs_currency": "usd", "per_page": 250,
                                     "page": page, "order": "market_cap_desc"},
                             timeout=30)
            if r.status_code == 429:
                print(f"rate limit at page {page}, sleep 60s"); time.sleep(60); continue
            r.raise_for_status()
            data = r.json()
            if not data: break
            coins.extend(data)
            print(f"  page {page}: {len(data)} coins")
        except Exception as e:
            print(f"  page {page}: {e}"); break
        time.sleep(12)
    return coins


def get_mcap_history(coin_id):
    for attempt in range(1, 4):
        try:
            r = requests.get(f"{BASE}/coins/{coin_id}/market_chart",
                             params={"vs_currency": "usd", "days": "max", "interval": "daily"},
                             timeout=60)
            if r.status_code == 429:
                print(f"    rate limit, sleep 90s"); time.sleep(90); continue
            if r.status_code in (400, 404):
                return None
            r.raise_for_status()
            data = r.json().get("market_caps", [])
            if not data: return None
            df = pd.DataFrame(data, columns=["timestamp", "mcap"])
            df["timestamp"] = df["timestamp"].astype("int64")
            return df
        except Exception as e:
            if attempt < 3: time.sleep(30)
    return None


def fetch_mode():
    print("🔍 Mode: FETCH")
    coins = get_coins_list()
    print(f"Total: {len(coins)}")
    with open(STATE_DIR / "coins.json", "w") as f:
        json.dump([{"id": c["id"], "symbol": c["symbol"].upper()} for c in coins], f)

    if SHARD_INDEX >= 0:
        coins = [c for i, c in enumerate(coins) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"Shard {SHARD_INDEX}/{SHARD_TOTAL}: {len(coins)}")

    today = datetime.now(timezone.utc).date()
    for i, c in enumerate(coins, 1):
        sym = c["symbol"].upper()
        cid = c["id"]
        out = CG_DIR / f"{sym}_mcap.cpk"
        if out.exists():
            mt = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
            if mt.date() == today:
                continue
        print(f"[{i}/{len(coins)}] {sym}")
        df = get_mcap_history(cid)
        if df is None or df.empty:
            time.sleep(2.5); continue
        df = df.rename(columns={"mcap": "close"})
        df["open"] = df["close"]; df["high"] = df["close"]
        df["low"] = df["close"]; df["volume"] = 0.0
        save_df_as_cpk(df, out)
        time.sleep(2.5)


def aggregate_mode():
    print("🔍 Mode: AGGREGATE")
    coins_file = STATE_DIR / "coins.json"
    if not coins_file.exists():
        print("❌ coins.json missing - run fetch first"); sys.exit(1)
    coins = json.load(open(coins_file))

    series = {}
    for c in coins:
        sym = c["symbol"].upper()
        p = CG_DIR / f"{sym}_mcap.cpk"
        if not p.exists(): continue
        try:
            df = load_cpk_as_df(p)
            series[sym] = df.set_index("timestamp")["close"]
        except Exception:
            continue

    if not series:
        print("❌ No mcap data"); sys.exit(1)

    print(f"📊 Combining {len(series)} coins")
    combined = pd.DataFrame(series)
    total = combined.sum(axis=1).rename("total")

    # Total
    total_df = pd.DataFrame({
        "timestamp": total.index,
        "close": total.values, "open": total.values,
        "high": total.values, "low": total.values, "volume": 0.0,
    })
    save_df_as_cpk(total_df, DOM_DIR / "_CG_TOTAL.cpk")
    print(f"✅ Total saved: {len(total)} days")

    # Each coin
    saved = 0
    for sym in combined.columns:
        dom = (combined[sym] / total * 100).dropna()
        if len(dom) < 100: continue
        out_df = pd.DataFrame({
            "timestamp": dom.index,
            "close": dom.values, "open": dom.values,
            "high": dom.values, "low": dom.values, "volume": 0.0,
        })
        save_df_as_cpk(out_df, DOM_DIR / f"{sym}_1D_cg.cpk")
        saved += 1
    print(f"✅ {saved} dominance files saved")


if __name__ == "__main__":
    if MODE == "fetch": fetch_mode()
    elif MODE == "aggregate": aggregate_mode()
