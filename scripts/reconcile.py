#!/usr/bin/env python3
"""reconcile.py — مقایسه TradingView و CoinGecko"""
from pathlib import Path
import pandas as pd
from cpk_utils import load_cpk_as_df

TV_DIR = Path("data/tv")
CG_DIR = Path("data/coingecko")
OUT_DIR = Path("data/reconciliation")
OUT_DIR.mkdir(parents=True, exist_ok=True)

MATCHES = {
    "BTC.D": "BTC_MCAP", "ETH.D": "ETH_MCAP",
    "USDT.D": "USDT_MCAP", "USDC.D": "USDC_MCAP",
}


def load_tv(ticker):
    path = TV_DIR / f"{ticker}_1D.cpk"
    if not path.exists():
        return pd.DataFrame()
    df = load_cpk_as_df(path)
    return df[["timestamp", "close"]].rename(columns={"close": "tv_value"})


def load_cg(ticker):
    path = CG_DIR / f"{MATCHES[ticker]}.cpk"
    if not path.exists():
        return pd.DataFrame()
    df = load_cpk_as_df(path)
    return df[["timestamp", "market_cap"]].rename(columns={"market_cap": "coin_mcap"})


def main():
    rows = []
    for ticker in MATCHES:
        tv = load_tv(ticker)
        cg = load_cg(ticker)
        if tv.empty or cg.empty:
            print(f"⚠️ {ticker}: missing data")
            continue
        tv["date"] = pd.to_datetime(tv["timestamp"], unit="ms").dt.date
        cg["date"] = pd.to_datetime(cg["timestamp"], unit="ms").dt.date
        merged = pd.merge(tv, cg, on="date", how="inner")
        if merged.empty:
            continue
        merged["ticker"] = ticker
        rows.append(merged[["date", "ticker", "tv_value", "coin_mcap"]])
        print(f"✅ {ticker}: {len(merged)} common dates")

    if rows:
        report = pd.concat(rows, ignore_index=True)
        out = OUT_DIR / "report.csv"
        report.to_csv(out, index=False)
        print(f"\n📊 Report: {out} ({len(report)} rows)")


if __name__ == "__main__":
    main()
