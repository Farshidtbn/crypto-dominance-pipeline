#!/usr/bin/env python3
"""upload_to_release.py — آپلود فایل‌های CPK به GitHub Releases با rotate خودکار"""
import os, sys, json
from pathlib import Path
import requests

REPO = os.environ["GITHUB_REPOSITORY"]     # "Farshidtbn/crypto-dominance-pipeline"
TOKEN = os.environ["GITHUB_TOKEN"]          # خودکار توسط Actions ست می‌شود
DATA_DIR = Path("data")
MAX_RELEASE_SIZE_MB = 1500                  # هر release حداکثر ۱.۵GB
TAG_PREFIX = "data-"


def gh_api(path, method="GET", **kwargs):
    url = f"https://api.github.com/repos/{REPO}{path}"
    headers = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}
    r = requests.request(method, url, headers=headers, **kwargs)
    r.raise_for_status()
    return r.json() if r.text else {}


def get_or_create_release(part):
    """release را پیدا یا می‌سازد. اگر پر شده، part بعدی."""
    tag = f"{TAG_PREFIX}{part:03d}"
    try:
        return gh_api(f"/releases/tags/{tag}")
    except requests.HTTPError:
        return gh_api("/releases", method="POST", json={
            "tag_name": tag,
            "name": f"Data Part {part}",
            "body": "Auto-generated data release",
            "draft": False,
        })


def get_release_assets_size(release_id):
    assets = gh_api(f"/releases/{release_id}/assets?per_page=100")
    return sum(a["size"] for a in assets) / (1024 * 1024)  # MB


def find_current_part():
    """release جاری که هنوز جا دارد را پیدا می‌کند"""
    page = 1
    while True:
        releases = gh_api(f"/releases?per_page=100&page={page}")
        if not releases: break
        data_releases = [r for r in releases if r["tag_name"].startswith(TAG_PREFIX)]
        data_releases.sort(key=lambda r: r["tag_name"], reverse=True)
        for rel in data_releases:
            size = get_release_assets_size(rel["id"])
            if size < MAX_RELEASE_SIZE_MB:
                return int(rel["tag_name"].replace(TAG_PREFIX, "")), rel["id"], size
        page += 1
    return 1, None, 0


def upload_file(release_id, filepath):
    """آپلود یک فایل به release"""
    name = filepath.name
    data = filepath.read_bytes()
    url = f"https://uploads.github.com/repos/{REPO}/releases/{release_id}/assets"
    headers = {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/octet-stream"}
    r = requests.post(url, headers=headers, params={"name": name}, data=data)
    r.raise_for_status()


def main():
    if not DATA_DIR.exists():
        print("No data dir"); return
    cpk_files = list(DATA_DIR.rglob("*.cpk"))
    print(f"Found {len(cpk_files)} CPK files")

    part, release_id, cur_size = find_current_part()
    if release_id is None:
        rel = get_or_create_release(part)
        release_id = rel["id"]
        cur_size = 0
    print(f"Using release part {part} ({cur_size:.1f} MB used)")

    for fp in cpk_files:
        size_mb = fp.stat().st_size / (1024 * 1024)
        if cur_size + size_mb > MAX_RELEASE_SIZE_MB:
            part += 1
            rel = get_or_create_release(part)
            release_id = rel["id"]
            cur_size = 0
            print(f"→ New release part {part}")
        try:
            upload_file(release_id, fp)
            cur_size += size_mb
        except Exception as e:
            print(f"❌ {fp.name}: {e}")


if __name__ == "__main__":
    main()
