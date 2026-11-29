#!/usr/bin/env python3
"""fetch_ccxt_all.py — 26 صرافی با ccxt، همه جفت‌ها، همه تایم‌فریم‌ها، از 2020"""
import os, time, sys
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import ccxt
from cpk_utils import save_df_as_cpk, load_cpk_as_df

DATA_DIR = Path("data/exchanges")
DATA_DIR.mkdir(parents=True, exist_ok=True)
FAILED_FILE = DATA_DIR / "failed_items.txt"
START_MS = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)

# همه صرافی‌های ccxt که خواستید
EXCHANGES = [
    'binance', 'okx', 'bybit', 'kucoin', 'gateio', 'mexc', 'bitget',
    'htx', 'bitfinex', 'poloniex', 'coinbase', 'kraken',
    'lbank', 'bingx', 'cryptocom', 'bitmart', 'whitebit', 'xt',
    'phemex', 'coinex', 'ascendex', 'bitstamp', 'bitrue', 'woo', 'btse', 'bitvavo',
]

# ccxt این تایم‌فریم‌ها را می‌شناسد (نرمال‌شده)
TIMEFRAMES = ['1m', '5m', '15m', '30m', '1h', '4h', '1d', '1w', '1M']

QUOTE_FILTER = {'USDT', 'USDC', 'BTC', 'ETH', 'BUSD', 'FDUSD', 'DAI', 'TUSD'}

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))


def load_failed():
    return [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()] if FAILED_FILE.exists() else []


def save_failed(items):
    FAILED_FILE.parent.mkdir(parents=True, exist_ok=True)
    FAILED_FILE.write_text("\n".join(sorted(set(items))))


def get_pairs(ex, exchange_name):
    try:
        markets = ex.load_markets()
    except Exception as e:
        print(f"❌ {exchange_name}: load_markets - {e}")
        return []
    pairs = []
    for sym, m in markets.items():
        if m.get('spot') and m.get('quote') in QUOTE_FILTER and m.get('active', True):
            pairs.append(sym)
    return pairs


def fetch_pair(ex, symbol, tf, since_ms):
    """دریافت همه کندل‌ها با pagination. در صورت خطا raise می‌کند."""
    all_ohlcv = []
    cur = since_ms
    while cur < int(time.time() * 1000):
        batch = ex.fetch_ohlcv(symbol, tf, since=cur, limit=1000)
        if not batch:
            break
        all_ohlcv.extend(batch)
        cur = batch[-1][0] + 1
        if len(batch) < 1000:
            break
        time.sleep(ex.rateLimit / 1000)
    return all_ohlcv


def process_pair(ex, exchange_name, symbol, tf, failures):
    safe = symbol.replace('/', '-').replace(':', '-')
    out = DATA_DIR / exchange_name / f"{safe}_{tf}.cpk"
    out.parent.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, 4):
        try:
            # incremental اگر فایل هست
            if out.exists():
                old = load_cpk_as_df(out)
                last_ts = int(old['timestamp'].max())
                since = last_ts + 1
                mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                if mtime.date() == datetime.now(timezone.utc).date():
                    return "skip"
            else:
                old = None
                since = START_MS

            ohlcv = fetch_pair(ex, symbol, tf, since)
            if not ohlcv:
                return "empty"

            df = pd.DataFrame(ohlcv, columns=['timestamp','open','high','low','close','volume'])
            df['timestamp'] = df['timestamp'].astype('int64')
            for c in ['open','high','low','close','volume']:
                df[c] = df[c].astype(float)

            if old is not None:
                df = pd.concat([old, df], ignore_index=True).drop_duplicates('timestamp', keep='last').sort_values('timestamp')

            save_df_as_cpk(df, out)
            return "new" if old is None else "inc"
        except ccxt.RateLimitExceeded:
            print(f"  ⏳ {symbol}@{tf}: rate limit, sleep 60s")
            time.sleep(60)
            continue
        except ccxt.BadSymbol:
            return "empty"
        except ccxt.NotSupported:
            return "empty"
        except Exception as e:
            if attempt < 3:
                time.sleep(5 * attempt)
            else:
                failures.append(f"{exchange_name}|{symbol}|{tf}")
                return f"fail: {e}"
    return "fail"


def main():
    # ۱) failedهای قبلی
    prev = load_failed()
    if prev:
        print(f"♻️ Retrying {len(prev)} failed items")
        still = []
        for item in prev:
            parts = item.split('|')
            if len(parts) != 3: continue
            ex_name, sym, tf = parts
            if ex_name not in EXCHANGES: continue
            try:
                ex = getattr(ccxt, ex_name)({'enableRateLimit': True, 'options': {'defaultType': 'spot'}})
                res = process_pair(ex, ex_name, sym, tf, still)
                print(f"  {item}: {res}")
            except Exception as e:
                still.append(item)
        save_failed(still)
        print(f"✅ Retry done: {len(still)} still failing")

    # ۲) پردازش هر صرافی
    for ex_name in EXCHANGES:
        try:
            ex = getattr(ccxt, ex_name)({'enableRateLimit': True, 'options': {'defaultType': 'spot'}})
        except Exception as e:
            print(f"❌ {ex_name}: {e}")
            continue

        pairs = get_pairs(ex, ex_name)
        if not pairs: continue
        if SHARD_INDEX >= 0:
            pairs = [p for i, p in enumerate(pairs) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"\n🎯 {ex_name}: {len(pairs)} pairs (shard {SHARD_INDEX}/{SHARD_TOTAL})")

        failures = []
        for i, symbol in enumerate(pairs, 1):
            if i % 20 == 0:
                print(f"  [{i}/{len(pairs)}]")
            for tf in TIMEFRAMES:
                # skip timeframes پشتیبانی نشده توسط صرافی
                if not ex.has.get('fetchOHLCV'):
                    continue
                process_pair(ex, ex_name, symbol, tf, failures)
            time.sleep(0.1)

        existing = load_failed()
        save_failed(existing + failures)
        print(f"  ✅ {ex_name} done. failures: {len(failures)}")

    print(f"\n📋 Total failures: {len(load_failed())}")
    sys.exit(0)


if __name__ == "__main__":
    main()
