#!/usr/bin/env python3
"""fetch_symbol_list.py — گرفتن همه‌ی نمادهای CRYPTOCAP از TradingView"""
import requests
from pathlib import Path

OUT = Path("data/tv_symbols.txt")


def fetch_from_screener():
    url = "https://scanner.tradingview.com/global/scan"
    payload = {
        "filter": [{"left": "exchange", "operation": "equal", "right": "CRYPTOCAP"}],
        "options": {"lang": "en"},
        "markets": ["crypto"],
        "columns": ["name", "close"],
        "sort": {"sortBy": "name", "sortOrder": "asc"},
        "range": [0, 5000],
    }
    try:
        r = requests.post(url, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        symbols = []
        for row in data.get("data", []):
            full_name = row["s"]
            if ":" in full_name:
                symbols.append(full_name.split(":", 1)[1])
        return symbols
    except Exception as e:
        print(f"❌ Screener failed: {e}")
        return []


def main():
    OUT.parent.mkdir(parents=True, exist_ok=True)
    symbols = fetch_from_screener()
    if symbols:
        OUT.write_text("\n".join(symbols), encoding="utf-8")
        print(f"✅ Saved {len(symbols)} symbols to {OUT}")
    else:
        print("⚠️ Could not fetch from screener. Keeping old list if exists.")
        if not OUT.exists():
            OUT.write_text("BTC.D\nETH.D\n", encoding="utf-8")


if __name__ == "__main__":
    main()
