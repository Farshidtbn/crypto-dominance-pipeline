#!/usr/bin/env python3
"""پاکسازی کامل data/tv برای شروع از صفر"""
from pathlib import Path
from collections import Counter
import sys

TV_DIR = Path("data/tv")
FAILED = Path("data/tv_failed_items.txt")
MARKER = Path("data/.backfill_dominance_done")

def main():
    if not TV_DIR.exists():
        print(f"❌ {TV_DIR} not found"); sys.exit(1)
    
    files = list(TV_DIR.glob("*.cpk"))
    print(f"📊 Total CPK files: {len(files)}")
    
    # آمار به تفکیک تایم‌فریم
    by_tf = Counter()
    for f in files:
        parts = f.stem.split("_")
        if len(parts) >= 2:
            # اگه مثل BTC.D_1D یا BTC.D_1h_2026-12
            for p in parts[1:]:
                if p in ("1m","3m","5m","15m","30m","45m","1h","2h","3h","4h","1D","1W","1M","3M","6M","12M"):
                    by_tf[p] += 1
                    break
    
    print("\n📈 By timeframe:")
    for tf, count in sorted(by_tf.items()):
        print(f"  {tf}: {count} files")
    
    # حذف همه
    print(f"\n🗑️ Deleting all {len(files)} files...")
    deleted = 0
    for f in files:
        try:
            f.unlink()
            deleted += 1
        except Exception as e:
            print(f"❌ {f.name}: {e}")
    
    # حذف فایل‌های جانبی
    if FAILED.exists():
        FAILED.unlink()
        print("🗑️ Deleted failed_items.txt")
    if MARKER.exists():
        MARKER.unlink()
        print("🗑️ Deleted .backfill_dominance_done")
    
    print(f"\n✅ Deleted {deleted} files")
    print(f"📊 Remaining: {len(list(TV_DIR.glob('*.cpk')))}")

if __name__ == "__main__":
    main()
