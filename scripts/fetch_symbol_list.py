#!/usr/bin/env python3
"""fetch_symbol_list.py — ادغام scanner + CoinGecko، بدون بازنویسی"""
import requests, time
from pathlib import Path

OUT = Path("data/tv_symbols.txt")

def fetch_from_screener():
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
        symbols = [row["s"].split(":", 1)[1] for row in r.json().get("data", []) if ":" in row["s"]]
        print(f"🌐 Screener: {len(symbols)}")
        return symbols
    except Exception as e:
        print(f"❌ Screener: {e}")
        return []

def fetch_from_coingecko():
    symbols = []
    for page in range(1, 21):  # 5000 ارز
        try:
            r = requests.get(
                "https://api.coingecko.com/api/v3/coins/markets",
                params={"vs_currency": "usd", "per_page": 250, "page": page, "order": "market_cap_desc"},
                timeout=30,
            )
            r.raise_for_status()
            data = r.json()
            if not data: break
            for coin in data:
                sym = coin.get("symbol", "").upper()
                if sym: symbols.append(f"{sym}.D")
            print(f"  CoinGecko page {page}: {len(data)}")
        except Exception as e:
            print(f"  CoinGecko page {page}: {e}")
            break
        time.sleep(2)
    return list(dict.fromkeys(symbols))

def main():
    existing = []
    if OUT.exists():
        existing = [l.strip() for l in OUT.read_text().splitlines() if l.strip()]
        print(f"📂 Existing: {len(existing)}")

    scanner = fetch_from_screener()
    cg = fetch_from_coingecko() if len(scanner) < 2000 else []
    special = ["TOTAL","TOTAL2","TOTAL3","TOTALES","TOTAL2ES","TOTAL3ES",
               "OTHERS","TOTALE50","TOTALE100","TOTALDEFI","STABLE.C.D"]
    combined = list(dict.fromkeys(special + existing + scanner + cg))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text("\n".join(combined), encoding="utf-8")
    print(f"✅ Saved {len(combined)} (scanner={len(scanner)}, cg={len(cg)}, existing={len(existing)})")

if __name__ == "__main__":
    main()
