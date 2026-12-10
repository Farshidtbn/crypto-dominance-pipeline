class TimeoutError(Exception):
    pass

def timeout_handler(signum, frame):
    raise TimeoutError("fetch timeout")

def parse_timestamp_safe(df, ts_col):
    """timestamp را به میلی‌ثانیه تبدیل می‌کند، با تشخیص نوع ورودی"""
    series = df[ts_col]
    if pd.api.types.is_datetime64_any_dtype(series):
        # already datetime64[ns]
        ms = series.astype("int64") // 10**6
    elif pd.api.types.is_integer_dtype(series):
        max_val = int(abs(series.max()))
        if max_val > 1e17:   # nanoseconds
            ms = series // 10**6
        elif max_val > 1e14: # microseconds
            ms = series // 10**3
        elif max_val > 1e11: # milliseconds
            ms = series.astype("int64")
        else:                # seconds
            ms = series * 1000
    else:
        # string datetime
        ms = pd.to_datetime(series).astype("int64") // 10**6
    return ms.astype("int64")

def fetch_one(tv, symbol, interval_name, n_bars, is_logged_in):
    max_attempts = 2 if is_logged_in else 1
    for attempt in range(1, max_attempts + 1):
        try:
            signal.signal(signal.SIGALRM, timeout_handler)
            signal.alarm(30)
            try:
                df = tv.get_hist(symbol=symbol, exchange="CRYPTOCAP",
                                 interval=INTERVALS[interval_name], n_bars=n_bars)
            finally:
                signal.alarm(0)
            if df is None or df.empty:
                return "empty", pd.DataFrame()
            df = df.reset_index()
            ts_col = "datetime" if "datetime" in df.columns else df.columns[0]
            df["timestamp"] = parse_timestamp_safe(df, ts_col)
            # validate: timestamp باید > 2020 باشد
            if df["timestamp"].max() < 1577836800000:  # 2020-01-01
                print(f"  ⚠️ {symbol}@{interval_name}: timestamps invalid (max={df['timestamp'].max()})")
                return "empty", pd.DataFrame()
            keep = ["timestamp"] + [c for c in ["open","high","low","close","volume"] if c in df.columns]
            return "ok", df[keep].sort_values("timestamp").reset_index(drop=True)
        except TimeoutError:
            print(f"  ⏱️ {symbol}@{interval_name}: timeout 30s")
            return "empty", pd.DataFrame()
        except Exception as e:
            if attempt < max_attempts:
                time.sleep(2)
    return "failed", pd.DataFrame()
