#!/usr/bin/env python3
"""fetch_tv_dominance.py — همه تایم‌فریم‌ها، shard-based، لیست خودکار از screener"""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone

import requests
import pandas as pd
from tvDatafeed import TvDatafeed, Interval

from cpk_utils import save_df_as_cpk, append_df_to_monthly_cpk

TV_DIR = Path("data/tv")
TV_DIR.mkdir(parents=True, exist_ok=True)
SYMBOLS_FILE = Path("data/tv_symbols.txt")

# --- گرفتن لیست نمادها از screener (ادغام شده) ---
def fetch_symbols_from_screener():
    url = "https://scanner.tradingview.com/global/scan"
    payload = {
        "filter": [{"left": "exchange", "operation": "equal", "right": "CRYPTOCAP"}],
        "options": {"lang": "en"},
        "markets": ["crypto"],
        "columns": ["name"],
        "sort": {"sortBy": "name", "sortOrder": "asc"},
        "range": [0, 5000],
    }
    try:
        r = requests.post(url, json=payload, timeout=60)
        r.raise_for_status()
        data = r.json()
        symbols = [row["s"].split(":", 1)[1] for row in data.get("data", []) if ":" in row["s"]]
        print(f"🌐 Screener returned {len(symbols)} symbols")
        return symbols
    except Exception as e:
        print(f"❌ Screener failed: {e}")
        return []

FALLBACK = [
    "BTC.D","ETH.D","USDT.D","USDC.D","TOTAL","TOTAL2","TOTAL3","TOTALES","TOTAL2ES","TOTAL3ES",
    "OTHERS","TOTALE50","TOTALE100","TOTALDEFI","STABLE.C.D",
    "BNB.D","SOL.D","XRP.D","DOGE.D","ADA.D","TRX.D","TON.D","AVAX.D","SHIB.D","DOT.D","LINK.D",
    "BCH.D","NEAR.D","LTC.D","ICP.D","UNI.D","APT.D","FIL.D","HBAR.D","ARB.D","OP.D","INJ.D",
    "VET.D","MKR.D","GRT.D","AAVE.D","SAND.D","MANA.D","AXS.D","CRV.D","COMP.D","ZEC.D","XMR.D",
    "ETC.D","XLM.D","ALGO.D","EOS.D","ATOM.D","FTM.D","RUNE.D","KAVA.D","ROSE.D","GALA.D",
    "APE.D","WLD.D","PEPE.D","FLOKI.D","BONK.D","WIF.D","JTO.D","TIA.D","SEI.D","SUI.D",
    "STRK.D","ENA.D","EIGEN.D","POPCAT.D","RAY.D","JUP.D","DYDX.D","CAKE.D","FET.D","AR.D",
    "FLOW.D","HNT.D","IOTA.D","JASMY.D","KAS.D","KSM.D","MINA.D","NEO.D","XTZ.D","LUNA.D","LUNC.D","UST.D","USTC.D",
]

# بارگذاری یا ساخت لیست
if SYMBOLS_FILE.exists():
    ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
    print(f"📂 Loaded {len(ALL_SYMBOLS)} from {SYMBOLS_FILE}")
else:
    fresh = fetch_symbols_from_screener()
    if len(fresh) > len(FALLBACK):
        ALL_SYMBOLS = fresh
        SYMBOLS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SYMBOLS_FILE.write_text("\n".join(fresh), encoding="utf-8")
        print(f"💾 Saved {len(fresh)} to {SYMBOLS_FILE}")
    else:
        ALL_SYMBOLS = FALLBACK
        print(f"📋 Using fallback: {len(ALL_SYMBOLS)} symbols")

# Shard
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
if SHARD_INDEX >= 0:
    DOMINANCE_SYMBOLS = [s for i, s in enumerate(ALL_SYMBOLS) if i % SHARD_TOTAL == SHARD_INDEX]
    print(f"🔀 Shard {SHARD_INDEX+1}/{SHARD_TOTAL}: {len(DOMINANCE_SYMBOLS)}")
else:
    DOMINANCE_SYMBOLS = ALL_SYMBOLS

# Timeframes
_CANDIDATES = {
    "1m":["in_1_minute"],"3m":["in_3_minute"],"5m":["in_5_minute"],"15m":["in_15_minute"],
    "30m":["in_30_minute"],"45m":["in_45_minute"],"1h":["in_1_hour"],"2h":["in_2_hour"],
    "3h":["in_3_hour"],"4h":["in_4_hour"],"1D":["in_daily"],"1W":["in_weekly"],
    "1M":["in_monthly"],"3M":["in_3_monthly","in_3_month"],
    "6M":["in_6_monthly","in_6_month"],"12M":["in_12_monthly","in_12_month"],
}
INTERVALS = {}
for lbl, cands in _CANDIDATES.items():
    for a in cands:
        if hasattr(Interval, a):
            INTERVALS[lbl] = getattr(Interval, a)
            break
print(f"📋 Timeframes: {list(INTERVALS.keys())}")

DAILY_OR_HIGHER = {"1D","1W","1M","3M","6M","12M"}
BACKFILL_INTERVALS = {k for k in INTERVALS if k in DAILY_OR_HIGHER}
INCREMENTAL_INTERVALS = {k for k in INTERVALS if k not in DAILY_OR_HIGHER}
N_BARS_BACKFILL = 5000
N_BARS_INCREMENTAL = 500
MAX_RETRIES = 3
RETRY_DELAY = 10
REQ_SLEEP = 0.3

def fetch_one(tv, symbol, interval_name, n_bars):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            df = tv.get_hist(symbol=symbol, exchange="CRYPTOCAP",
                             interval=INTERVALS[interval_name], n_bars=n_bars)
            if df is not None and not df.empty:
                df = df.reset_index()
                ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
                df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
                keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
                return df[keep].sort_values("timestamp").reset_index(drop=True)
            print(f"  ⚠️ {symbol} @ {interval_name}: empty (skip)")
            return pd.DataFrame()
        except Exception as e:
            print(f"  ❌ {symbol} @ {interval_name}: {e} ({attempt}/{MAX_RETRIES})")
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY)
    return pd.DataFrame()

def main():
    tv = TvDatafeed()
    total_rows = 0
    failed = 0
    for symbol in DOMINANCE_SYMBOLS:
        for interval_name in INTERVALS:
            time.sleep(REQ_SLEEP)
            if interval_name in BACKFILL_INTERVALS:
                out = TV_DIR / f"{symbol}_{interval_name}.cpk"
                if out.exists():
                    mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                    if mtime.date() == datetime.now(timezone.utc).date():
                        continue
                df = fetch_one(tv, symbol, interval_name, N_BARS_BACKFILL)
                if not df.empty:
                    save_df_as_cpk(df, out)
                    print(f"  ✅ {symbol} @ {interval_name}: {len(df)}")
                    total_rows += len(df)
                else:
                    failed += 1
            elif interval_name in INCREMENTAL_INTERVALS:
                df = fetch_one(tv, symbol, interval_name, N_BARS_INCREMENTAL)
                if not df.empty:
                    n = append_df_to_monthly_cpk(df, TV_DIR, symbol, interval_name)
                    print(f"  ✅ {symbol} @ {interval_name}: {len(df)} (monthly)")
                    total_rows += n
                else:
                    failed += 1
    print(f"\n📊 Total: {total_rows} | Failed: {failed}")
    sys.exit(0)

if __name__ == "__main__":
    main()
