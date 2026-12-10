#!/usr/bin/env python3
"""پاکسازی فایل‌های CPK با timestamp خراب (1970-01)"""
from pathlib import Path
import sys

TV_DIR = Path("data/tv")

def main():
    if not TV_DIR.exists():
        print(f"❌ {TV_DIR} not found"); sys.exit(1)
    
    all_files = list(TV_DIR.glob("*.cpk"))
    bad_files = [f for f in all_files if "1970-01" in f.name]
    
    print(f"📊 Total CPK: {len(all_files)}")
    print(f"🗑️ Corrupted (1970-01): {len(bad_files)}")
    
    deleted = 0
    for f in bad_files:
        try:
            f.unlink()
            deleted += 1
        except Exception as e:
            print(f"❌ {f.name}: {e}")
    
    print(f"✅ Deleted {deleted} files")
    print(f"📊 Remaining: {len(list(TV_DIR.glob('*.cpk')))}")

if __name__ == "__main__":
    main()
