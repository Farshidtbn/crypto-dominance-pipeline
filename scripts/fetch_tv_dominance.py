#!/usr/bin/env python3
"""TV dominance with proxy rotation + tvkit fallback"""
import os, sys, time, signal, random
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd

TV_DIR = Path("data/tv")
TV_DIR.mkdir(parents=True, exist_ok=True)
SYMBOLS_FILE = Path("data/tv_symbols.txt")
PROXY_CACHE = Path("data/proxies.txt")

MODE = os.environ.get("MODE", "daily")
IS_BACKFILL = os.environ.get("BACKFILL_MODE", "0") == "1"
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))
FAILED_FILE = Path(f"data/tv_failed_{MODE}.txt")
BACKFILL_DONE_FILE = Path(f"data/.backfill_{MODE}_done")

if IS_BACKFILL and BACKFILL_DONE_FILE.exists():
    print(f"✅ backfill done → incremental")
    IS_BACKFILL = False

if not SYMBOLS_FILE.exists():
    print(f"❌ {SYMBOLS_FILE} missing"); sys.exit(1)
ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text().splitlines() if l.strip()]

SYMBOLS = [s for i, s in enumerate(ALL_SYMBOLS) if SHARD_INDEX < 0 or i % SHARD_TOTAL == SHARD_INDEX]
print(f"📂 {len(ALL_SYMBOLS)} symbols | shard {SHARD_INDEX}/{SHARD_TOTAL}: {len(SYMBOLS)} | mode={MODE}")

if MODE == "daily":
    TF_LABELS = ["1D", "1W", "1M"]
    N_BARS = 5000
else:
    TF_LABELS = ["1m", "5m", "15m", "30m", "1h", "4h"]
    N_BARS = 500

# ============ PROXY FETCHER ============
def fetch_proxies():
    """جمع‌آوری پروکسی‌های رایگان از چند منبع"""
    proxies = []
    sources = [
        ("https://www.proxy-list.download/api/v1/get?type=https", None),
        ("https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all", None),
        ("https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt", None),
    ]
    for url, _ in sources:
        try:
            r = requests.get(url, timeout=15)
            if r.status_code == 200:
                for line in r.text.strip().split("\n"):
                    line = line.strip()
                    if line and ":" in line and not line.startswith("#"):
                        proxies.append(line)
        except:
            pass
    # dedupe
    return list(set(proxies))


def test_proxy(proxy, timeout=5):
    """تست سریع: پروکسی به TradingView وصل می‌شود؟"""
    try:
        r = requests.get(
            "https://scanner.tradingview.com/global/scan",
            proxies={"http": f"http://{proxy}", "https": f"http://{proxy}"},
            timeout=timeout,
            headers={"User-Agent": "Mozilla/5.0"}
        )
        return r.status_code < 500
    except:
        return False


def get_working_proxies(min_count=3, max_test=20):
    """پروکسی‌های کارکرده را پیدا کن"""
    if PROXY_CACHE.exists():
        cached = [l.strip() for l in PROXY_CACHE.read_text().splitlines() if l.strip()]
        if len(cached) >= min_count:
            print(f"✅ {len(cached)} proxies from cache")
            return cached
    
    all_proxies = fetch_proxies()
    print(f"📥 Fetched {len(all_proxies)} proxies")
    random.shuffle(all_proxies)
    
    working = []
    for p in all_proxies[:max_test]:
        if test_proxy(p):
            working.append(p)
            print(f"  ✅ {p}")
            if len(working) >= min_count:
                break
    
    if working:
        PROXY_CACHE.parent.mkdir(parents=True, exist_ok=True)
        PROXY_CACHE.write_text("\n".join(working))
    
    print(f"📊 {len(working)} working proxies")
    return working


# ============ TV CLIENT با PROXY ============
def try_tv_via_proxy(proxy, symbol, interval_label, n_bars):
    """مستقیم از TV API با proxy - برای CRYPTOCAP"""
    tf_map = {
        "1m":"1", "5m":"5", "15m":"15", "30m":"30",
        "1h":"60", "4h":"240", "1D":"D", "1W":"W", "1M":"M"
    }
    resolution = tf_map.get(interval_label)
    if not resolution:
        return "empty", None
    
    url = f"https://symbol-search.tradingview.com/symbol_search/"
    # روش جایگزین: از خود API history استفاده کنیم
    try:
        # تست اول: نماد وجود دارد؟
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https://www.tradingview.com/",
            "Origin": "https://www.tradingview.com",
        }
        # endpoint history
        payload = {
            "symbols": {
                "tickers": [f"CRYPTOCAP:{symbol}"],
                "query": {"types": []}
            },
            "columns": ["open", "high", "low", "close", "volume"]
        }
        r = requests.post(
            "https://scanner.tradingview.com/crypto/scan",
            json={"symbols": {"tickers": [f"CRYPTOCAP:{symbol}"]}, "columns": ["close", "change"]},
            proxies={"http": f"http://{proxy}", "https": f"http://{proxy}"},
            headers=headers,
            timeout=15
        )
        if r.status_code != 200:
            return "failed", None
        data = r.json()
        if not data.get("data"):
            return "empty", None
        return "ok_exists", None  # فقط تست وجود
    except:
        return "failed", None


# ============ TVKIT FALLBACK ============
def try_tvkit(symbol, interval_label, n_bars):
    """tvkit - async library با backoff خودکار"""
    try:
        import asyncio
        from tvkit.api.chart.ohlcv import OHLCV
        
        async def _fetch():
            async with OHLCV() as client:
                df = await client.get_hist(
                    symbol=symbol, exchange="CRYPTOCAP",
                    interval=interval_label, n_bars=n_bars
                )
                return df
        
        df = asyncio.run(_fetch())
        if df is not None and not df.empty:
            df = df.reset_index()
            ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
            df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
            keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
            return "ok", df[keep].sort_values("timestamp").reset_index(drop=True)
        return "empty", None
    except Exception as e:
        print(f"    tvkit error: {e}")
        return "failed", None


# ============ MAIN FETCH با MULTI-FALLBACK ============
def fetch_one(symbol, interval_label, n_bars, working_proxies):
    """سه روش: tvdatafeed مستقیم، tvkit، tvdatafeed+proxy"""
    
    # روش ۱: tvdatafeed مستقیم (شاید کار کند)
    try:
        from tvDatafeed import TvDatafeed, Interval
        tv = TvDatafeed()
        interval_map = {
            "1m": Interval.in_1_minute, "5m": Interval.in_5_minute,
            "15m": Interval.in_15_minute, "30m": Interval.in_30_minute,
            "1h": Interval.in_1_hour, "4h": Interval.in_4_hour,
            "1D": Interval.in_daily, "1W": Interval.in_weekly,
            "1M": Interval.in_monthly,
        }
        df = tv.get_hist(symbol=symbol, exchange="CRYPTOCAP",
                         interval=interval_map[interval_label], n_bars=n_bars)
        if df is not None and not df.empty:
            df = df.reset_index()
            ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
            df["timestamp"] = pd.to_datetime(df[ts_col]).astype("int64") // 10**6
            keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
            return "ok", df[keep].sort_values("timestamp").reset_index(drop=True), "tvdatafeed"
    except:
        pass
    
    # روش ۲: tvkit
    status, df = try_tvkit(symbol, interval_label, n_bars)
    if status == "ok":
        return "ok", df, "tvkit"
    
    return "failed", None, "all_failed"


def main():
    # اول پروکسی‌ها را آماده کن
    print("🌐 Preparing proxies...")
    working_proxies = get_working_proxies(min_count=3)
    
    stats = {"ok": 0, "empty": 0, "failed": 0, "skip": 0}
    methods = {"tvdatafeed": 0, "tvkit": 0, "all_failed": 0}
    new_failed = []
    
    # Retry previous failures first
    prev_failed = []
    if FAILED_FILE.exists():
        prev_failed = [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()]
    
    if prev_failed:
        print(f"♻️ Retrying {len(prev_failed)} failures")
        remaining = []
        for item in prev_failed:
            parts = item.split("|")
            if len(parts) != 2: continue
            sym, tf = parts
            if tf not in TF_LABELS: continue
            status, df, method = fetch_one(sym, tf, N_BARS, working_proxies)
            if status == "ok":
                out = TV_DIR / f"{sym}_{tf}.cpk"
                try:
                    from cpk_utils import save_df_as_cpk
                    save_df_as_cpk(df, out)
                    stats["ok"] += 1
                except:
                    remaining.append(item)
            elif status == "failed":
                remaining.append(item)
        FAILED_FILE.write_text("\n".join(remaining))
        print(f"  → {len(remaining)} still failed")
    
    # Main loop
    today = datetime.now(timezone.utc).date()
    for i, symbol in enumerate(SYMBOLS, 1):
        if i % 5 == 0:
            print(f"[{i}/{len(SYMBOLS)}] ok={stats['ok']} fail={stats['failed']}")
        for tf in TF_LABELS:
            time.sleep(1.0)  # فاصله بین درخواست‌ها
            
            if tf in ("1D", "1W", "1M"):
                out = TV_DIR / f"{symbol}_{tf}.cpk"
                if out.exists() and not IS_BACKFILL:
                    mt = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                    if mt.date() == today:
                        stats["skip"] += 1; continue
            
            status, df, method = fetch_one(symbol, tf, N_BARS, working_proxies)
            stats[status] += 1
            methods[method] += 1
            
            if status == "ok":
                try:
                    from cpk_utils import save_df_as_cpk
                    if tf in ("1D", "1W", "1M"):
                        save_df_as_cpk(df, TV_DIR / f"{symbol}_{tf}.cpk")
                    else:
                        from cpk_utils import append_df_to_monthly_cpk
                        append_df_to_monthly_cpk(df, TV_DIR, symbol, tf)
                except Exception as e:
                    print(f"  save error: {e}")
                    new_failed.append(f"{symbol}|{tf}")
            elif status == "failed":
                new_failed.append(f"{symbol}|{tf}")
    
    # Save failed
    all_failed = prev_failed + new_failed
    FAILED_FILE.write_text("\n".join(sorted(set(all_failed))))
    
    print(f"\n📊 {stats}")
    print(f"🔧 Methods used: {methods}")
    print(f"📋 Failed: {len(all_failed)}")
    
    # Only mark done if success rate is reasonable
    total = stats["ok"] + stats["empty"] + stats["failed"]
    if IS_BACKFILL and stats["ok"] > 30 and stats["ok"] / max(total, 1) > 0.3:
        BACKFILL_DONE_FILE.write_text(datetime.now(timezone.utc).isoformat())
        print(f"✅ {MODE} backfill DONE ({stats['ok']} files)")
    else:
        print(f"⚠️ backfill NOT marked done (ok={stats['ok']})")
    
    sys.exit(0)

if __name__ == "__main__":
    main()
