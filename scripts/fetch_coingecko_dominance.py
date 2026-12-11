#!/usr/bin/env python3
"""CoinGecko dominance - with retry, failed tracking, resume"""
import os, time, sys, json
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

CG_DIR = Path("data/cg_mcap")
DOM_DIR = Path("data/dominance_computed")
STATE_DIR = Path("data/cg_state")
FAILED_FILE = STATE_DIR / "failed.txt"
for d in (CG_DIR, DOM_DIR, STATE_DIR):
    d.mkdir(parents=True, exist_ok=True)

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
MODE = os.environ.get("CG_MODE", "fetch")

BASE = "https://api.coingecko.com/api/v3"


def load_failed():
    if not FAILED_FILE.exists(): return []
    return [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()]

def save_failed(items):
    FAILED_FILE.write_text("\n".join(sorted(set(items))))

def get_coins_list():
    coins = []
    for page in range(1, 11):
        try:
            r = requests.get(f"{BASE}/coins/markets",
                             params={"vs_currency": "usd", "per_page": 250,
                                     "page": page, "order": "market_cap_desc"},
                             timeout=30)
            if r.status_code == 429:
                print(f"rate limit, sleep 60s"); time.sleep(60); continue
            r.raise_for_status()
            data = r.json()
            if not data: break
            coins.extend(data)
        except Exception as e:
            print(f"page {page}: {e}"); break
        time.sleep(15)
    return coins

def get_mcap_history(coin_id, max_retries=3):
    for attempt in range(1, max_retries + 1):
        try:
            r = requests.get(f"{BASE}/coins/{coin_id}/market_chart",
                             params={"vs_currency": "usd", "days": "max", "interval": "daily"},
                             timeout=60)
            if r.status_code == 429:
                print(f"    rate limit, sleep {60*attempt}s")
                time.sleep(60 * attempt); continue
            if r.status_code in (400, 404):
                return "not_found", None
            r.raise_for_status()
            data = r.json().get("market_caps", [])
            if not data: return "empty", None
            df = pd.DataFrame(data, columns=["timestamp", "mcap"])
            df["timestamp"] = df["timestamp"].astype("int64")
            return "ok", df
        except Exception as e:
            if attempt < max_retries:
                time.sleep(30 * attempt)
    return "failed", None

def fetch_mode():
    print("🔍 FETCH mode")
    
    # اگر لیست coins موجود است، استفاده کن؛ وگرنه fetch کن
    coins_file = STATE_DIR / "coins.json"
    if coins_file.exists():
        coins = json.load(open(coins_file))
        print(f"Using existing coins.json: {len(coins)}")
    else:
        raw = get_coins_list()
        coins = [{"id": c["id"], "symbol": c["symbol"].upper()} for c in raw]
        json.dump(coins, open(coins_file, "w"))
        print(f"Fetched {len(coins)} coins")

    # اول failedهای قبلی
    failed_syms = load_failed()
    if failed_syms:
        print(f"♻️ Retrying {len(failed_syms)} failed")
        retry_coins = [c for c in coins if c["symbol"] in failed_syms]
        remaining = [c for c in coins if c["symbol"] not in failed_syms]
        coins = retry_coins + remaining

    # Shard
    if SHARD_INDEX >= 0:
        coins = [c for i, c in enumerate(coins) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"Shard {SHARD_INDEX}/{SHARD_TOTAL}: {len(coins)}")

    today = datetime.now(timezone.utc).date()
    new_failed = []
    stats = {"ok": 0, "skip": 0, "not_found": 0, "failed": 0}
    
    for i, c in enumerate(coins, 1):
        sym = c["symbol"].upper()
        cid = c["id"]
        if i % 50 == 0:
            print(f"[{i}/{len(coins)}] ok={stats['ok']} fail={stats['failed']}")
        out = CG_DIR / f"{sym}_mcap.cpk"
        if out.exists():
            mt = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
            if mt.date() == today:
                stats["skip"] += 1
                continue
        status, df = get_mcap_history(cid)
        if status == "ok" and df is not None and not df.empty:
            df = df.rename(columns={"mcap": "close"})
            df["open"] = df["close"]; df["high"] = df["close"]
            df["low"] = df["close"]; df["volume"] = 0.0
            save_df_as_cpk(df, out)
            stats["ok"] += 1
        elif status == "not_found":
            stats["not_found"] += 1
        else:
            new_failed.append(sym)
            stats["failed"] += 1
        time.sleep(2.5)
    
    save_failed(load_failed() + new_failed)
    print(f"\n📊 {stats}")
    print(f"📋 Failed: {len(load_failed())}")

def aggregate_mode():
    print("🔍 AGGREGATE mode")
    coins = json.load(open(STATE_DIR / "coins.json"))
    series = {}
    for c in coins:
        p = CG_DIR / f"{c['symbol'].upper()}_mcap.cpk"
        if not p.exists(): continue
        try:
            df = load_cpk_as_df(p)
            series[c["symbol"].upper()] = df.set_index("timestamp")["close"]
        except Exception:
            continue
    if not series:
        print("❌ No data"); sys.exit(1)
    print(f"📊 Combining {len(series)} coins")
    combined = pd.DataFrame(series)
    total = combined.sum(axis=1).rename("total")
    total_df = pd.DataFrame({
        "timestamp": total.index, "close": total.values,
        "open": total.values, "high": total.values,
        "low": total.values, "volume": 0.0,
    })
    save_df_as_cpk(total_df, DOM_DIR / "_CG_TOTAL_1D.cpk")
    print(f"✅ _CG_TOTAL_1D: {len(total)} days")
    
    saved = 0
    for sym in combined.columns:
        dom = (combined[sym] / total * 100).dropna()
        if len(dom) < 30: continue
        out_df = pd.DataFrame({
            "timestamp": dom.index, "close": dom.values,
            "open": dom.values, "high": dom.values,
            "low": dom.values, "volume": 0.0,
        })
        # 1D
        save_df_as_cpk(out_df, DOM_DIR / f"{sym}_1D.cpk")
        # 1W (resample) - از 1D ساخته می‌شود
        try:
            s = dom.copy()
            s.index = pd.to_datetime(s.index, unit="ms")
            w = s.resample("W").last().dropna()
            if len(w) > 10:
                wdf = pd.DataFrame({
                    "timestamp": w.index.astype("int64") // 10**6,
                    "close": w.values, "open": w.values,
                    "high": w.values, "low": w.values, "volume": 0.0,
                })
                save_df_as_cpk(wdf, DOM_DIR / f"{sym}_1W.cpk")
            # 1M
            m = s.resample("ME").last().dropna()
            if len(m) > 5:
                mdf = pd.DataFrame({
                    "timestamp": m.index.astype("int64") // 10**6,
                    "close": m.values, "open": m.values,
                    "high": m.values, "low": m.values, "volume": 0.0,
                })
                save_df_as_cpk(mdf, DOM_DIR / f"{sym}_1M.cpk")
        except Exception as e:
            pass
        saved += 1
    print(f"✅ {saved} dominance files (1D, 1W, 1M)")

if __name__ == "__main__":
    if MODE == "fetch": fetch_mode()
    elif MODE == "aggregate": aggregate_mode()
