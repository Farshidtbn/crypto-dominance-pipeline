#!/usr/bin/env python3
"""cpk_utils.py — پل بین pandas DataFrame و فرمت CPK"""
import sys
from pathlib import Path

# اجازه‌ی import کردن candle_pack از ریشه ریپو
_repo_root = Path(__file__).parent.parent
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))

import numpy as np
import pandas as pd
import candle_pack


def save_df_as_cpk(df, out_path: Path, unit: str = "ms"):
    """ذخیره DataFrame (با ستون timestamp به میلی‌ثانیه) به فایل CPK"""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df = df.sort_values("timestamp").drop_duplicates(subset="timestamp", keep="last")
    names = ["timestamp"] + [c for c in ["open", "high", "low", "close", "volume"] if c in df.columns]
    cols = {"timestamp": df["timestamp"].values.astype(np.int64)}
    for c in names[1:]:
        cols[c] = df[c].values.astype(np.float64)
    blob = candle_pack.encode(names, cols, unit=unit)
    with open(out_path, "wb") as f:
        f.write(blob)
    return out_path


def load_cpk_as_df(path: Path):
    """خواندن یک فایل CPK و برگرداندن DataFrame با timestamp به میلی‌ثانیه"""
    names, cols, unit = candle_pack.read_any(str(path))
    df = pd.DataFrame({k: v for k, v in cols.items()})
    if unit == "s":
        df["timestamp"] = df["timestamp"] * 1000
    elif unit == "us":
        df["timestamp"] = df["timestamp"] // 1000
    return df


def append_df_to_monthly_cpk(df, base_dir: Path, symbol: str, interval: str):
    """ذخیره افزایشی: هر ماه یک فایل CPK جدا"""
    if df.empty:
        return 0
    df = df.copy()
    df["month"] = pd.to_datetime(df["timestamp"], unit="ms").dt.strftime("%Y-%m")
    count = 0
    for month, group in df.groupby("month"):
        out_path = Path(base_dir) / f"{symbol}_{interval}_{month}.cpk"
        clean = group.drop(columns=["month"])
        if out_path.exists():
            old = load_cpk_as_df(out_path)
            merged = pd.concat([old, clean], ignore_index=True)
            merged = merged.drop_duplicates(subset="timestamp", keep="last").sort_values("timestamp")
            save_df_as_cpk(merged, out_path)
            count += len(merged)
        else:
            save_df_as_cpk(clean, out_path)
            count += len(clean)
    return count
