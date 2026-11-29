# جایگزین بلوک بارگذاری (خط ~۵۰):
if SYMBOLS_FILE.exists():
    ALL_SYMBOLS = [l.strip() for l in SYMBOLS_FILE.read_text(encoding="utf-8").splitlines() if l.strip()]
    print(f"📂 Loaded {len(ALL_SYMBOLS)} from {SYMBOLS_FILE}")
else:
    fresh = fetch_symbols_from_screener()
    if len(fresh) > len(FALLBACK):
        ALL_SYMBOLS = fresh
        SYMBOLS_FILE.parent.mkdir(parents=True, exist_ok=True)
        SYMBOLS_FILE.write_text("\n".join(fresh), encoding="utf-8")
        print(f"💾 Saved {len(fresh)} to {SYMBOLS_FILE}")
    else:
        ALL_SYMBOLS = FALLBACK
        print(f"📋 Using fallback: {len(ALL_SYMBOLS)} symbols")
