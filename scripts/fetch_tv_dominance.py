#!/usr/bin/env python3
"""fetch_tv_dominance.py — استخراج دامیننس‌های TradingView در همه تایم‌فریم‌های موجود"""
import sys
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
from tvDatafeed import TvDatafeed, Interval

from cpk_utils import save_df_as_cpk, append_df_to_monthly_cpk

TV_DIR = Path("data/tv")
TV_DIR.mkdir(parents=True, exist_ok=True)

DOMINANCE_SYMBOLS = [
    "TOTAL", "TOTAL2", "TOTAL3", "TOTALES", "TOTAL2ES", "TOTAL3ES",
    "OTHERS", "TOTALE50", "TOTALE100", "TOTALDEFI",
    "BTC.D", "ETH.D", "USDT.D", "USDC.D", "STABLE.C.D",
    "SOL.D", "XRP.D", "BNB.D", "ADA.D", "DOGE.D", "DOT.D", "LINK.D",
]

# نام‌های احتمالی هر تایم‌فریم در نسخه‌های مختلف کتابخانه
_INTERVAL_CANDIDATES = {
    "1m":   ["in_1_minute"],
    "3m":   ["in_3_minute"],
    "5m":   ["in_5_minute"],
    "15m":  ["in_15_minute"],
    "30m":  ["in_30_minute"],
    "45m":  ["in_45_minute"],
    "1h":   ["in_1_hour"],
    "2h":   ["in_2_hour"],
    "3h":   ["in_3_hour"],
    "4h":   ["in_4_hour"],
    "1D":   ["in_daily"],
    "1W":   ["in_weekly"],
    "1M":   ["in_monthly"],
    "3M":   ["in_3_monthly", "in_3_month"],
    "6M":   ["in_6_monthly", "in_6_month"],
    "12M":  ["in_12_monthly", "in_12_month"],
}

# ساخت دیکشنری فقط با تایم‌فریم‌هایی که در این نسخه وجود دارند
INTERVALS = {}
for label, candidates in _INTERVAL_CANDIDATES.items():
    for attr in candidates:
        if hasattr(Interval, attr):
            INTERVALS[label] = getattr(Interval, attr)
            break
    else:
        print(f"⚠️ تایم‌فریم {label} در این نسخه موجود نیست، رد شد.")

print(f"📋 تایم‌فریم‌های در دسترس: {list(INTERVALS.keys())}")

# تعیین پویا: هر تایم‌فریم روزانه یا بالاتر → backfill؛ بقیه → incremental
DAILY_OR_HIGHER = {"1D", "1W", "1M", "3M", "6M", "12M"}
BACKFILL_INTERVALS = {k for k in INTERVALS if k in DAILY_OR_HIGHER}
INCREMENTAL_INTERVALS = {k for k in INTERVALS if k not in DAILY_OR_HIGHER}

N_BARS_BACKFILL = 5000
N_BARS_INCREMENTAL = 500


def fetch_one(tv, symbol, interval_name, n_bars):
    try:
        df = tv.get_hist(
            symbol=symbol, exchange="CRYPTOCAP",
            interval=INTERVALS[interval_name], n_bars=n_bars,
        )
        if df is None or df.empty:
            print(f"  ⚠️ {symbol} @ {interval_name}: empty")
            return pd.DataFrame()
        df = df.reset_index()
        ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
        df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
        keep = ["timestamp"] + [c for c in ["open", "high", "low", "close", "volume"] if c in df.columns]
        return df[keep].sort_values("timestamp").reset_index(drop=True)
    except Exception as e:
        print(f"  ❌ {symbol} @ {interval_name}: {e}")
        return pd.DataFrame()


def main():
    tv = TvDatafeed()
    total_rows = 0
    for symbol in DOMINANCE_SYMBOLS:
        for interval_name in INTERVALS:
            if interval_name in BACKFILL_INTERVALS:
                out_path = TV_DIR / f"{symbol}_{interval_name}.cpk"
                if out_path.exists():
                    mtime = datetime.fromtimestamp(out_path.stat().st_mtime, tz=timezone.utc)
                    if mtime.date() == datetime.now(timezone.utc).date():
                        continue
                df = fetch_one(tv, symbol, interval_name, N_BARS_BACKFILL)
                if not df.empty:
                    save_df_as_cpk(df, out_path)
                    print(f"  ✅ {symbol} @ {interval_name}: {len(df)} rows (backfill)")
                    total_rows += len(df)
            elif interval_name in INCREMENTAL_INTERVALS:
                df = fetch_one(tv, symbol, interval_name, N_BARS_INCREMENTAL)
                if not df.empty:
                    n = append_df_to_monthly_cpk(df, TV_DIR, symbol, interval_name)
                    print(f"  ✅ {symbol} @ {interval_name}: {len(df)} rows (incremental)")
                    total_rows += n
    print(f"\n📊 Total: {total_rows} rows in {TV_DIR}")


if __name__ == "__main__":
    main()
