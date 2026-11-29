#!/usr/bin/env python3
"""fetch_all_exchanges.py — 12 exchanges, all pairs, all timeframes, from 2020, with failure tracking"""
import os, sys, time
from pathlib import Path
from datetime import datetime, timezone
import requests
import pandas as pd
from cpk_utils import save_df_as_cpk, load_cpk_as_df

DATA_DIR = Path("data/exchanges")
DATA_DIR.mkdir(parents=True, exist_ok=True)
FAILED_FILE = DATA_DIR / "failed_items.txt"
START_MS = int(datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
TIMEFRAMES = ["1m", "5m", "15m", "30m", "1h", "4h", "1D", "1W", "1M"]


def load_failed():
    return [l.strip() for l in FAILED_FILE.read_text().splitlines() if l.strip()] if FAILED_FILE.exists() else []

def save_failed(items):
    FAILED_FILE.parent.mkdir(parents=True, exist_ok=True)
    FAILED_FILE.write_text("\n".join(sorted(set(items))))


# ============ BINANCE ============
def binance_pairs():
    try:
        r = requests.get("https://api.binance.com/api/v3/exchangeInfo", timeout=60); r.raise_for_status()
        return [(s["symbol"], s["quoteAsset"]) for s in r.json()["symbols"] if s["status"] == "TRADING" and s.get("isSpotTradingAllowed", True)]
    except Exception as e:
        print(f"❌ Binance pairs: {e}"); return []

def binance_fetch(symbol, tf, start):
    tf_map = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m","1h":"1h","4h":"4h","1D":"1d","1W":"1w","1M":"1M"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    rows, cur = [], start
    while True:
        r = requests.get("https://api.binance.com/api/v3/klines",
                         params={"symbol": symbol, "interval": interval, "startTime": cur, "limit": 1000}, timeout=30)
        if r.status_code == 429: time.sleep(60); continue
        if r.status_code in (400, 451): return pd.DataFrame()
        r.raise_for_status()
        data = r.json()
        if not data: break
        rows.extend(data)
        cur = data[-1][6] + 1
        if len(data) < 1000: break
        time.sleep(0.08)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","ct","qv","t","tbb","tbq","ig"])
    df["timestamp"] = df["timestamp"].astype("int64")
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]]


# ============ OKX ============
def okx_pairs():
    try:
        r = requests.get("https://www.okx.com/api/v5/public/instruments", params={"instType":"SPOT"}, timeout=60); r.raise_for_status()
        return [(i["instId"], i["quoteCcy"]) for i in r.json()["data"] if i["state"] == "live"]
    except Exception as e:
        print(f"❌ OKX pairs: {e}"); return []

def okx_fetch(symbol, tf, start):
    tf_map = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m","1h":"1H","4h":"4H","1D":"1Dutc","1W":"1Wutc","1M":"1Mutc"}
    bar = tf_map.get(tf)
    if not bar: return pd.DataFrame()
    rows, after = [], None
    while True:
        params = {"instId": symbol, "bar": bar, "limit": 300}
        if after: params["after"] = after
        r = requests.get("https://www.okx.com/api/v5/market/history-candles", params=params, timeout=30)
        if r.status_code == 429: time.sleep(60); continue
        r.raise_for_status()
        data = r.json().get("data", [])
        if not data: break
        rows.extend(data)
        oldest = int(data[-1][0])
        if oldest <= start: break
        after = str(oldest); time.sleep(0.1)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["ts","open","high","low","close","vol","vc","vq","confirm"])
    df["timestamp"] = df["ts"].astype("int64")
    df = df[df["timestamp"] >= start]
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]].sort_values("timestamp").reset_index(drop=True)


# ============ BYBIT ============
def bybit_pairs():
    try:
        r = requests.get("https://api.bybit.com/v5/market/instruments-info", params={"category":"spot","limit":1000}, timeout=60); r.raise_for_status()
        return [(i["symbol"], i["quoteCoin"]) for i in r.json()["result"]["list"]]
    except Exception as e:
        print(f"❌ Bybit pairs: {e}"); return []

def bybit_fetch(symbol, tf, start):
    tf_map = {"1m":"1","5m":"5","15m":"15","30m":"30","1h":"60","4h":"240","1D":"D","1W":"W","1M":"M"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    rows, end = [], None
    while True:
        params = {"category":"spot","symbol":symbol,"interval":interval,"limit":1000}
        if end: params["end"] = end
        r = requests.get("https://api.bybit.com/v5/market/kline", params=params, timeout=30)
        if r.status_code == 429: time.sleep(60); continue
        r.raise_for_status()
        data = r.json()["result"]["list"]
        if not data: break
        rows.extend(data)
        oldest = int(data[-1][0])
        if oldest <= start: break
        end = str(oldest - 1); time.sleep(0.1)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","turnover"])
    df["timestamp"] = df["timestamp"].astype("int64")
    df = df[df["timestamp"] >= start]
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]].sort_values("timestamp").reset_index(drop=True)


# ============ GATE.IO ============
def gate_pairs():
    try:
        r = requests.get("https://api.gateio.ws/api/v4/spot/currency_pairs", timeout=60); r.raise_for_status()
        return [(i["id"], i["quote"]) for i in r.json() if i.get("trade_status") == "tradable"]
    except Exception as e:
        print(f"❌ Gate pairs: {e}"); return []

def gate_fetch(symbol, tf, start):
    tf_map = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m","1h":"1h","4h":"4h","1D":"1d"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    rows = []
    cur = start // 1000
    now = int(time.time())
    step = 86400 * 30
    while cur < now:
        end = min(cur + step, now)
        r = requests.get("https://api.gateio.ws/api/v4/spot/candlesticks",
                         params={"currency_pair": symbol, "interval": interval, "from": cur, "to": end}, timeout=30)
        if r.status_code == 429: time.sleep(30); break
        if r.status_code in (400, 404): return pd.DataFrame()
        r.raise_for_status()
        data = r.json()
        if data:
            for x in data:
                rows.append((int(x[0])*1000, float(x[5]), float(x[3]), float(x[4]), float(x[2]), float(x[6])))
        cur = end + 1
        time.sleep(0.15)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
    df = df[df["timestamp"] >= start]
    return df.drop_duplicates("timestamp").sort_values("timestamp").reset_index(drop=True)


# ============ MEXC ============
def mexc_pairs():
    try:
        r = requests.get("https://api.mexc.com/api/v3/exchangeInfo", timeout=60); r.raise_for_status()
        return [(i["symbol"], i["quoteAsset"]) for i in r.json()["symbols"] if i.get("status") == "1"]
    except Exception as e:
        print(f"❌ MEXC pairs: {e}"); return []

def mexc_fetch(symbol, tf, start):
    tf_map = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m","1h":"60m","4h":"4h","1D":"1d","1W":"1W","1M":"1M"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    rows, cur = [], start
    while True:
        r = requests.get("https://api.mexc.com/api/v3/klines",
                         params={"symbol": symbol, "interval": interval, "startTime": cur, "limit": 1000}, timeout=30)
        if r.status_code == 429: time.sleep(30); continue
        if r.status_code == 400: return pd.DataFrame()
        r.raise_for_status()
        data = r.json()
        if not data: break
        rows.extend(data)
        cur = int(data[-1][6]) + 1
        if len(data) < 1000: break
        time.sleep(0.1)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","ct","qv","t","tbb","tbq","ig"])
    df["timestamp"] = df["timestamp"].astype("int64")
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]]


# ============ BITGET ============
def bitget_pairs():
    try:
        r = requests.get("https://api.bitget.com/api/v2/spot/public/symbols", timeout=60); r.raise_for_status()
        return [(i["symbol"], i["quoteCoin"]) for i in r.json()["data"] if i.get("status") == "online"]
    except Exception as e:
        print(f"❌ Bitget pairs: {e}"); return []

def bitget_fetch(symbol, tf, start):
    tf_map = {"1m":"1min","5m":"5min","15m":"15min","30m":"30min","1h":"1h","4h":"4h","1D":"1day","1W":"1week","1M":"1M"}
    granularity = tf_map.get(tf)
    if not granularity: return pd.DataFrame()
    rows, end = [], None
    while True:
        params = {"symbol": symbol, "granularity": granularity, "limit": 1000}
        if end: params["endTime"] = end
        r = requests.get("https://api.bitget.com/api/v2/spot/market/history-candles", params=params, timeout=30)
        if r.status_code == 429: time.sleep(30); break
        if r.status_code == 400: return pd.DataFrame()
        r.raise_for_status()
        data = r.json().get("data", [])
        if not data: break
        rows.extend(data)
        oldest = int(data[-1][0])
        if oldest <= start: break
        end = str(oldest - 1); time.sleep(0.1)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume","quote_volume","base_volume"])
    df["timestamp"] = df["timestamp"].astype("int64")
    df = df[df["timestamp"] >= start]
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    return df[["timestamp","open","high","low","close","volume"]].sort_values("timestamp").reset_index(drop=True)


# ============ HTX (Huobi) ============
def htx_pairs():
    try:
        r = requests.get("https://api.huobi.pro/v1/common/symbols", timeout=60); r.raise_for_status()
        return [(i["symbol"], i["quote-currency"]) for i in r.json()["data"] if i.get("state") == "online"]
    except Exception as e:
        print(f"❌ HTX pairs: {e}"); return []

def htx_fetch(symbol, tf, start):
    tf_map = {"1m":"1min","5m":"5min","15m":"15min","30m":"30min","1h":"60min","4h":"4hour","1D":"1day","1W":"1week","1M":"1mon"}
    period = tf_map.get(tf)
    if not period: return pd.DataFrame()
    rows, cur = [], start
    while cur < int(time.time() * 1000):
        r = requests.get("https://api.huobi.pro/market/history/kline",
                         params={"symbol": symbol, "period": period, "size": 2000}, timeout=30)
        if r.status_code == 429: time.sleep(30); break
        if r.status_code == 400: return pd.DataFrame()
        r.raise_for_status()
        data = r.json().get("data", [])
        if not data: break
        for x in data:
            rows.append((int(x["id"])*1000, float(x["open"]), float(x["high"]), float(x["low"]), float(x["close"]), float(x["vol"])))
        oldest = min(int(x["id"]) for x in data) * 1000
        if oldest <= cur: break
        cur = oldest - 1; time.sleep(0.1)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
    df = df[df["timestamp"] >= start]
    return df.drop_duplicates("timestamp").sort_values("timestamp").reset_index(drop=True)


# ============ KUCOIN ============
def kucoin_pairs():
    try:
        r = requests.get("https://api.kucoin.com/api/v1/symbols", timeout=60); r.raise_for_status()
        return [(i["symbol"], i["quoteCurrency"]) for i in r.json()["data"] if i["enableTrading"]]
    except Exception as e:
        print(f"❌ KuCoin pairs: {e}"); return []

def kucoin_fetch(symbol, tf, start):
    tf_map = {"1m":"1min","5m":"5min","15m":"15min","30m":"30min","1h":"1hour","4h":"4hour","1D":"1day"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    r = requests.get("https://api.kucoin.com/api/v1/market/candles",
                     params={"symbol": symbol, "type": interval}, timeout=30)
    if r.status_code == 429: time.sleep(60); return pd.DataFrame()
    if r.status_code == 400: return pd.DataFrame()
    r.raise_for_status()
    data = r.json().get("data", [])
    if not data: return pd.DataFrame()
    rows = [(int(x[0])*1000, float(x[1]), float(x[3]), float(x[4]), float(x[2]), float(x[5])) for x in data]
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
    return df[df["timestamp"] >= start].sort_values("timestamp").reset_index(drop=True)


# ============ COINBASE ============
def coinbase_pairs():
    try:
        r = requests.get("https://api.exchange.coinbase.com/products", timeout=60); r.raise_for_status()
        return [(i["id"], i["quote_currency"]) for i in r.json() if not i.get("trading_disabled")]
    except Exception as e:
        print(f"❌ Coinbase pairs: {e}"); return []

def coinbase_fetch(symbol, tf, start):
    tf_map = {"1m":60,"5m":300,"15m":900,"1h":3600,"4h":14400,"1D":86400}
    gran = tf_map.get(tf)
    if not gran: return pd.DataFrame()
    rows, cur = [], start
    while cur < int(time.time()*1000):
        end = min(cur + 300*1000*gran, int(time.time()*1000))
        r = requests.get(f"https://api.exchange.coinbase.com/products/{symbol}/candles",
                         params={"granularity": gran, "start": cur//1000, "end": end//1000}, timeout=30)
        if r.status_code == 429: time.sleep(30); continue
        if r.status_code in (400, 404): return pd.DataFrame()
        r.raise_for_status()
        data = r.json()
        if not data: break
        rows.extend(data)
        cur = end; time.sleep(0.15)
    if not rows: return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["ts","low","high","open","close","volume"])
    df["timestamp"] = df["ts"].astype("int64") * 1000
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    df = df[df["timestamp"] >= start]
    return df[["timestamp","open","high","low","close","volume"]].drop_duplicates("timestamp").sort_values("timestamp").reset_index(drop=True)


# ============ KRAKEN ============
def kraken_pairs():
    try:
        r = requests.get("https://api.kraken.com/0/public/AssetPairs", timeout=60); r.raise_for_status()
        return [(k, v["quote"]) for k, v in r.json()["result"].items()]
    except Exception as e:
        print(f"❌ Kraken pairs: {e}"); return []

def kraken_fetch(symbol, tf, start):
    tf_map = {"1m":1,"5m":5,"15m":15,"30m":30,"1h":60,"4h":240,"1D":1440,"1W":10080}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    r = requests.get("https://api.kraken.com/0/public/OHLC",
                     params={"pair": symbol, "interval": interval, "since": start//1000}, timeout=30)
    if r.status_code == 429: time.sleep(30); return pd.DataFrame()
    r.raise_for_status()
    result = r.json().get("result", {})
    key = next((k for k in result if k != "last"), None)
    if not key: return pd.DataFrame()
    df = pd.DataFrame(result[key], columns=["ts","open","high","low","close","vwap","volume","count"])
    df["timestamp"] = df["ts"].astype("int64") * 1000
    for c in ["open","high","low","close","volume"]: df[c] = df[c].astype(float)
    df = df[df["timestamp"] >= start]
    return df[["timestamp","open","high","low","close","volume"]].sort_values("timestamp").reset_index(drop=True)


# ============ BITFINEX ============
def bitfinex_pairs():
    try:
        r = requests.get("https://api-pub.bitfinex.com/v2/conf/pub:list:pair:exchange", timeout=60); r.raise_for_status()
        return [(p, p[3:]) for p in r.json()[0] if p.endswith("USD") and len(p) <= 10]
    except Exception as e:
        print(f"❌ Bitfinex pairs: {e}"); return []

def bitfinex_fetch(symbol, tf, start):
    tf_map = {"1m":"1m","5m":"5m","15m":"15m","30m":"30m","1h":"1h","4h":"4h","1D":"1D","1W":"1W"}
    t = tf_map.get(tf)
    if not t: return pd.DataFrame()
    r = requests.get(f"https://api-pub.bitfinex.com/v2/candles/trade:{t}:t{symbol}/hist",
                     params={"start": start, "limit": 10000, "sort": 1}, timeout=30)
    if r.status_code == 429: time.sleep(30); return pd.DataFrame()
    if r.status_code != 200: return pd.DataFrame()
    data = r.json()
    if not isinstance(data, list) or not data: return pd.DataFrame()
    rows = [(int(x[0]), float(x[1]), float(x[3]), float(x[4]), float(x[2]), float(x[5])) for x in data]
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
    return df[df["timestamp"] >= start].sort_values("timestamp").reset_index(drop=True)


# ============ POLONIEX ============
def poloniex_pairs():
    try:
        r = requests.get("https://api.poloniex.com/markets", timeout=60); r.raise_for_status()
        return [(i["symbol"], i.get("quoteCurrency", "USDT")) for i in r.json()]
    except Exception as e:
        print(f"❌ Poloniex pairs: {e}"); return []

def poloniex_fetch(symbol, tf, start):
    tf_map = {"1m":"MINUTE_1","5m":"MINUTE_5","15m":"MINUTE_15","30m":"MINUTE_30","1h":"HOUR_1","4h":"HOUR_4","1D":"DAY_1"}
    interval = tf_map.get(tf)
    if not interval: return pd.DataFrame()
    r = requests.get(f"https://api.poloniex.com/markets/{symbol}/candles",
                     params={"interval": interval, "startTime": start, "limit": 1000}, timeout=30)
    if r.status_code == 429: time.sleep(30); return pd.DataFrame()
    if r.status_code != 200: return pd.DataFrame()
    data = r.json()
    if not isinstance(data, list) or not data: return pd.DataFrame()
    rows = [(int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[5])) for x in data]
    df = pd.DataFrame(rows, columns=["timestamp","open","high","low","close","volume"])
    return df[df["timestamp"] >= start].sort_values("timestamp").reset_index(drop=True)


# ============ DISPATCH ============
EXCHANGES = {
    "BINANCE":  (binance_pairs,  binance_fetch),
    "OKX":      (okx_pairs,      okx_fetch),
    "BYBIT":    (bybit_pairs,    bybit_fetch),
    "GATE":     (gate_pairs,     gate_fetch),
    "MEXC":     (mexc_pairs,     mexc_fetch),
    "BITGET":   (bitget_pairs,   bitget_fetch),
    "HTX":      (htx_pairs,      htx_fetch),
    "KUCOIN":   (kucoin_pairs,   kucoin_fetch),
    "BITFINEX": (bitfinex_pairs, bitfinex_fetch),
    "POLONIEX": (poloniex_pairs, poloniex_fetch),
    "COINBASE": (coinbase_pairs, coinbase_fetch),
    "KRAKEN":   (kraken_pairs,   kraken_fetch),
}

SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "-1"))
SHARD_TOTAL = int(os.environ.get("SHARD_TOTAL", "1"))


def process_item(exchange, fetch_fn, symbol, tf, out_dir, failures):
    safe_sym = symbol.replace("/", "-")
    out = out_dir / f"{safe_sym}_{tf}.cpk"
    last_err = None
    for attempt in range(1, 4):
        try:
            if out.exists():
                mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=timezone.utc)
                if mtime.date() == datetime.now(timezone.utc).date(): return "skip"
                old = load_cpk_as_df(out)
                last_ts = int(old["timestamp"].max())
                new = fetch_fn(symbol, tf, last_ts + 1)
                if not new.empty:
                    merged = pd.concat([old, new], ignore_index=True).drop_duplicates("timestamp", keep="last").sort_values("timestamp")
                    save_df_as_cpk(merged, out)
                    return "inc"
                return "no-new"
            df = fetch_fn(symbol, tf, START_MS)
            if not df.empty:
                save_df_as_cpk(df, out)
                return "new"
            return "empty"
        except Exception as e:
            last_err = e
            if attempt < 3: time.sleep(5 * attempt)
    failures.append(f"{exchange}|{symbol}|{tf}")
    return f"fail: {last_err}"


def main():
    failed_list = load_failed()
    if failed_list:
        print(f"♻️ Retrying {len(failed_list)} failed items")
        still = []
        for item in failed_list:
            parts = item.split("|")
            if len(parts) != 3: continue
            ex, sym, tf = parts
            if ex not in EXCHANGES: continue
            out_dir = DATA_DIR / ex
            out_dir.mkdir(parents=True, exist_ok=True)
            res = process_item(ex, EXCHANGES[ex][1], sym, tf, out_dir, still)
            print(f"  {item}: {res}")
        save_failed(still)
    
    for ex_name, (pair_fn, fetch_fn) in EXCHANGES.items():
        pairs = pair_fn()
        if not pairs: continue
        if SHARD_INDEX >= 0:
            pairs = [p for i, p in enumerate(pairs) if i % SHARD_TOTAL == SHARD_INDEX]
        print(f"\n🎯 {ex_name}: {len(pairs)} pairs")
        ex_dir = DATA_DIR / ex_name
        ex_dir.mkdir(parents=True, exist_ok=True)
        failures = []
        for i, (sym, quote) in enumerate(pairs, 1):
            if i % 50 == 0: print(f"  [{i}/{len(pairs)}]")
            for tf in TIMEFRAMES:
                process_item(ex_name, fetch_fn, sym, tf, ex_dir, failures)
            time.sleep(0.1)
        existing = load_failed()
        save_failed(existing + failures)
        print(f"  ✅ {ex_name} done. failures: {len(failures)}")


if __name__ == "__main__":
    main()
