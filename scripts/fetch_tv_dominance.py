#!/usr/bin/env python3
"""fetch_tv_dominance.py — استخراج دامیننس‌های TradingView در همه تایم‌فریم‌ها"""
import sys
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
from tvDatafeed import TvDatafeed, Interval

from cpk_utils import save_df_as_cpk, append_df_to_monthly_cpk

TV_DIR = Path("data/tv")
TV_DIR.mkdir(parents=True, exist_ok=True)

# نمادهای دامیننس در TradingView
DOMINANCE_SYMBOLS = [
    "TOTAL", "TOTAL2", "TOTAL3", "TOTALES", "TOTAL2ES", "TOTAL3ES",
    "OTHERS", "TOTALE50", "TOTALE100", "TOTALDEFI",
    "BTC.D", "ETH.D", "USDT.D", "USDC.D", "STABLE.C.D",
    "SOL.D", "XRP.D", "BNB.D", "ADA.D", "DOGE.D", "DOT.D", "LINK.D",
]

INTERVALS = {
    "1m":   Interval.in_1_minute,
    "3m":   Interval.in_3_minute,
    "5m":   Interval.in_5_minute,
    "15m":  Interval.in_15_minute,
    "30m":  Interval.in_30_minute,
    "45m":  Interval.in_45_minute,
    "1h":   Interval.in_1_hour,
    "2h":   Interval.in_2_hour,
    "3h":   Interval.in_3_hour,
    "4h":   Interval.in_4_hour,
    "1D":   Interval.in_daily,
    "1W":   Interval.in_weekly,
    "1M":   Interval.in_monthly,
    "3M":   Interval.in_3_monthly,   # ← اصلاح شد
    "6M":   Interval.in_6_monthly,   # ← اصلاح شد
    "12M":  Interval.in_12_monthly,  # ← اصلاح شد
}

BACKFILL_INTERVALS = {"1D", "1W", "1M", "3M", "6M", "12M"}
INCREMENTAL_INTERVALS = {"1m", "3m", "5m", "15m", "30m", "45m", "1h", "2h", "3h", "4h"}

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
