#!/usr/bin/env python3
import requests
from pathlib import Path

OUT = Path("data/tv_symbols.txt")
OUT.parent.mkdir(parents=True, exist_ok=True)

def fetch_from_screener():
    """تلاش با scanner endpoint"""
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
        print(f"Screener returned {len(symbols)}")
        return symbols
    except Exception as e:
        print(f"Screener failed: {e}")
        return []

def fetch_from_coingecko():
    """روش جایگزین: CoinGecko top coins (رایگان، بدون key) → تبدیل به SYMBOL.D"""
    symbols = []
    for page in range(1, 11):   # 10 صفحه × 250 = 2500 ارز برتر
        try:
            r = requests.get(
                "https://api.coingecko.com/api/v3/coins/markets",
                params={"vs_currency": "usd", "per_page": 250, "page": page, "order": "market_cap_desc"},
                timeout=30,
            )
            r.raise_for_status()
            data = r.json()
            if not data:
                break
            for coin in data:
                sym = coin.get("symbol", "").upper()
                if sym:
                    symbols.append(f"{sym}.D")
            print(f"CoinGecko page {page}: {len(data)} coins")
        except Exception as e:
            print(f"CoinGecko page {page} failed: {e}")
            break
        import time; time.sleep(2)
    # حذف تکراری‌ها
    return list(dict.fromkeys(symbols))

def main():
    # اول screener، اگر کم بود CoinGecko
    symbols = fetch_from_screener()
    if len(symbols) < 1000:
        print("⚠️ Screener کم بود، استفاده از CoinGecko")
        cg = fetch_from_coingecko()
        if len(cg) > len(symbols):
            symbols = cg

    # اضافه کردن شاخص‌های خاص که در CoinGecko نیستند
    special = [
        "TOTAL", "TOTAL2", "TOTAL3", "TOTALES", "TOTAL2ES", "TOTAL3ES",
        "OTHERS", "TOTALE50", "TOTALE100", "TOTALDEFI", "STABLE.C.D",
    ]
    symbols = special + symbols
    symbols = list(dict.fromkeys(symbols))

    OUT.write_text("\n".join(symbols), encoding="utf-8")
    print(f"✅ Saved {len(symbols)} symbols to {OUT}")

if __name__ == "__main__":
    main()
