#!/usr/bin/env python3
"""CMC Historical Snapshots via HTML scraping (weekly from 2013)"""
import os, sys, time, re
from pathlib import Path
from datetime import datetime, timezone, timedelta
import requests
from bs4 import BeautifulSoup
import pandas as pd

DIR = Path("data/cmc_historical")
DIR.mkdir(parents=True, exist_ok=True)
FAILED = Path("data/cmc_failed.txt")
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))

# همه شنبه‌های ۲۰۱۳ تا الان
def get_all_sundays():
    dates = []
    start = datetime(2013, 4, 28)  # اولین snapshot CMC
    end = datetime.now(timezone.utc).replace(tzinfo=None)
    cur = start
    while cur <= end:
        dates.append(cur)
        cur += timedelta(days=7)
    return dates

def fetch_snapshot(date):
    """گرفتن top 100 در یک تاریخ"""
    date_str = date.strftime("%Y%m%d")
    url = f"https://coinmarketcap.com/historical/{date_str}/"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml",
        "Accept-Language": "en-US,en;q=0.9",
    }
    for attempt in range(1, 4):
        try:
            r = requests.get(url, headers=headers, timeout=30)
            if r.status_code == 404:
                return "not_found", None
            if r.status_code == 429:
                print(f"    rate limit, sleep 60s")
                time.sleep(60); continue
            r.raise_for_status()
            soup = BeautifulSoup(r.text, "lxml")
            
            # پیدا کردن جدول
            table = soup.find("table")
            if not table:
                return "empty", None
            
            rows = []
            for tr in table.find_all("tr")[1:]:  # skip header
                tds = tr.find_all("td")
                if len(tds) < 8: continue
                try:
                    rank = int(tds[1].get_text(strip=True).replace("#", ""))
                    name_cell = tds[2].get_text(strip=True)
                    # Extract symbol from name like "Bitcoin BTC"
                    parts = name_cell.split()
                    symbol = parts[-1].upper() if parts else ""
                    market_cap_text = tds[3].get_text(strip=True).replace("$", "").replace(",", "")
                    price_text = tds[4].get_text(strip=True).replace("$", "").replace(",", "")
                    circulating = tds[6].get_text(strip=True).replace(",", "").replace("$", "")
                    
                    market_cap = float(market_cap_text) if market_cap_text else 0
                    price = float(price_text) if price_text else 0
                    
                    if symbol and market_cap > 0:
                        rows.append({
                            "symbol": symbol,
                            "rank": rank,
                            "price": price,
                            "market_cap": market_cap,
                            "date": date.strftime("%Y-%m-%d"),
                        })
                except (ValueError, IndexError):
                    continue
            
            if not rows:
                return "empty", None
            return "ok", pd.DataFrame(rows)
        except Exception as e:
            if attempt < 3:
                time.sleep(20 * attempt)
    return "failed", None

def main():
    all_sundays = get_all_sundays()
    print(f"📅 Total {len(all_sundays)} weekly snapshots since 2013-04-28")
    
    if SHARD_INDEX >= 0:
        all_sundays = [d for i, d in enumerate(all_sundays) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"🔀 Shard {SHARD_INDEX}/{SHARD_TOTAL}: {len(all_sundays)}")
    
    stats = {"ok": 0, "not_found": 0, "empty": 0, "failed": 0, "skip": 0}
    failures = []
    
    for i, date in enumerate(all_sundays, 1):
        if i % 20 == 0:
            print(f"[{i}/{len(all_sundays)}] ok={stats['ok']} fail={stats['failed']}")
        out = DIR / f"snapshot_{date.strftime('%Y-%m-%d')}.parquet"
        if out.exists():
            stats["skip"] += 1; continue
        
        status, df = fetch_snapshot(date)
        stats[status] += 1
        
        if status == "ok":
            try:
                df.to_parquet(out)
            except Exception:
                df.to_csv(out.with_suffix(".csv"), index=False)
        elif status == "failed":
            failures.append(date.strftime("%Y-%m-%d"))
        
        time.sleep(3)  # فاصله بین snapshots
    
    if failures:
        FAILED.parent.mkdir(parents=True, exist_ok=True)
        FAILED.write_text("\n".join(failures))
    
    print(f"\n📊 {stats}")
    if failures:
        print(f"📋 Failed: {len(failures)} dates")

if __name__ == "__main__":
    main()
