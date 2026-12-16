#!/usr/bin/env python3
"""
BoxCast bulk exporter.

What it does
  1. Lists every broadcast on your account that has a recording.
  2. For each one, asks BoxCast to prepare an MP4 (or m4a with --audio-only)
     and waits until a download URL is ready.
  3. Writes every link to links.csv, and (with --download) saves each file
     to disk right away, because the links expire after roughly 6-8 hours.

It is resumable: progress is saved in manifest.json, so you can stop it
(Ctrl+C) and run it again and it picks up where it left off.

Setup
  pip install requests
  export BOXCAST_CLIENT_ID=""
  export BOXCAST_SECRET=""

Usage
  python boxcast_export.py --limit 3 --download     # try 3 videos first
  python boxcast_export.py --download               # everything
  python boxcast_export.py                          # links only (they expire fast)

API reference: https://boxcast.github.io/boxcast_api/
"""
import argparse
import csv
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

AUTH_URL = "https://auth.boxcast.com/oauth2/token"
API = "https://rest.boxcast.com"
POLL_SECONDS = 10
POLL_TIMEOUT = 60 * 60  # give up on one recording after an hour

lock = threading.Lock()


class BoxCast:
    def __init__(self, client_id, secret):
        self.client_id = client_id
        self.secret = secret
        self.http = requests.Session()
        self.token = None
        self.token_lock = threading.Lock()

    def login(self):
        with self.token_lock:
            r = requests.post(
                AUTH_URL,
                data={"grant_type": "client_credentials", "scope": "owner"},
                auth=(self.client_id, self.secret),
                timeout=60,
            )
            if r.status_code != 200:
                sys.exit(f"Login failed ({r.status_code}): {r.text}")
            self.token = r.json()["access_token"]

    def request(self, method, path, **kw):
        if not self.token:
            self.login()
        for attempt in range(8):
            headers = {"Authorization": f"Bearer {self.token}"}
            try:
                r = self.http.request(method, API + path, headers=headers, timeout=120, **kw)
            except requests.RequestException:
                time.sleep(2 ** attempt)
                continue
            if r.status_code == 401:
                self.login()
                continue
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
                continue
            return r
        raise RuntimeError(f"{method} {path} kept failing")


def safe(name):
    return re.sub(r"[^\w\-. ]+", "_", name).strip()[:80] or "untitled"


def load_manifest(path):
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return {}


def save_manifest(path, manifest):
    with lock:
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(manifest, f, indent=1)
        os.replace(tmp, path)


def list_broadcasts(api, limit=None):
    """Page through all broadcasts that have a recording, oldest first."""
    found, page = [], 0
    while True:
        r = api.request(
            "GET",
            "/account/broadcasts",
            params={"filter.has_recording": "true", "s": "starts_at", "l": 100, "p": page},
        )
        if r.status_code != 200:
            sys.exit(f"Listing failed ({r.status_code}): {r.text}")
        items = r.json()
        if not items:
            break
        found.extend(items)
        print(f"  listed {len(found)} broadcasts...", end="\r")
        if limit and len(found) >= limit:
            return found[:limit]
        pagination = json.loads(r.headers.get("X-Pagination", "{}") or "{}")
        if "next" not in pagination or pagination["next"] in (None, page):
            if len(items) < 100:
                break
        page = pagination.get("next", page + 1)
        if page is None:
            break
    print()
    return found


def prepare_and_get_url(api, recording_id, audio_only):
    """Request the MP4 conversion and wait for the signed URL."""
    url_key = "audio_download_url" if audio_only else "download_url"
    status_key = "audio_download_status" if audio_only else "download_status"

    def get():
        r = api.request("GET", f"/account/recordings/{recording_id}")
        r.raise_for_status()
        return r.json()

    info = get()
    if info.get(status_key) == "ready" and info.get(url_key):
        return info[url_key]

    r = api.request(
        "POST",
        f"/account/recordings/{recording_id}/download",
        json={"audio_only": bool(audio_only)},
    )
    if r.status_code not in (200, 201):
        raise RuntimeError(f"prepare failed ({r.status_code}): {r.text[:200]}")

    deadline = time.time() + POLL_TIMEOUT
    while time.time() < deadline:
        time.sleep(POLL_SECONDS)
        info = get()
        status = info.get(status_key, "")
        if status == "ready" and info.get(url_key):
            return info[url_key]
        if status == "failed":
            raise RuntimeError("BoxCast reported the download as failed")
    raise RuntimeError("timed out waiting for download to be ready")


def save_file(url, dest):
    if os.path.exists(dest):
        return
    part = dest + ".part"
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(part, "wb") as f:
            for chunk in r.iter_content(1024 * 1024):
                f.write(chunk)
    os.replace(part, dest)


def process(api, entry, args, out_dir, manifest, manifest_path):
    bid = entry["id"]
    rec = manifest[bid]
    if rec.get("file") and os.path.exists(rec["file"]):
        return bid, "already saved"

    if not rec.get("recording_id"):
        r = api.request("GET", f"/account/broadcasts/{bid}")
        r.raise_for_status()
        rec["recording_id"] = r.json().get("recording_id", "")
    if not rec["recording_id"]:
        rec["error"] = "no recording_id"
        save_manifest(manifest_path, manifest)
        return bid, "no recording"

    try:
        url = prepare_and_get_url(api, rec["recording_id"], args.audio_only)
        rec["download_url"] = url
        rec["url_fetched_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        rec.pop("error", None)
        if args.download:
            ext = "m4a" if args.audio_only else "mp4"
            date = (rec.get("starts_at") or "")[:10]
            dest = os.path.join(out_dir, "videos", f"{date}_{safe(rec['name'])}_{bid}.{ext}")
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            save_file(url, dest)
            rec["file"] = dest
        save_manifest(manifest_path, manifest)
        return bid, "ok"
    except Exception as e:  # keep going on individual failures
        rec["error"] = str(e)
        save_manifest(manifest_path, manifest)
        return bid, f"error: {e}"


def write_csv(path, manifest):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["name", "date", "broadcast_id", "viewer_url", "download_url",
                    "url_fetched_at", "saved_file", "error"])
        for bid, r in manifest.items():
            w.writerow([r.get("name"), (r.get("starts_at") or "")[:10], bid,
                        r.get("viewer_url"), r.get("download_url", ""),
                        r.get("url_fetched_at", ""), r.get("file", ""), r.get("error", "")])


def main():
    ap = argparse.ArgumentParser(description="Export download links / files from BoxCast")
    ap.add_argument("--out", default="boxcast_export", help="output folder")
    ap.add_argument("--download", action="store_true", help="also save each file to disk")
    ap.add_argument("--audio-only", action="store_true", help="get m4a audio instead of mp4")
    ap.add_argument("--workers", type=int, default=3, help="parallel jobs (default 3)")
    ap.add_argument("--limit", type=int, help="only process the first N (for a test run)")
    args = ap.parse_args()

    cid, secret = os.environ.get("BOXCAST_CLIENT_ID"), os.environ.get("BOXCAST_SECRET")
    if not cid or not secret:
        sys.exit("Set BOXCAST_CLIENT_ID and BOXCAST_SECRET first (see top of this file).")

    os.makedirs(args.out, exist_ok=True)
    manifest_path = os.path.join(args.out, "manifest.json")
    csv_path = os.path.join(args.out, "links.csv")
    manifest = load_manifest(manifest_path)

    api = BoxCast(cid, secret)
    api.login()

    print("Listing broadcasts with recordings...")
    broadcasts = list_broadcasts(api, args.limit)
    print(f"Found {len(broadcasts)} broadcasts with recordings.")
    for b in broadcasts:
        manifest.setdefault(b["id"], {}).update({
            "name": b.get("name", ""),
            "starts_at": b.get("starts_at", ""),
            "viewer_url": b.get("viewer_url", ""),
        })
    save_manifest(manifest_path, manifest)

    done = 0
    try:
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = [pool.submit(process, api, b, args, args.out, manifest, manifest_path)
                       for b in broadcasts]
            for fut in as_completed(futures):
                bid, status = fut.result()
                done += 1
                print(f"[{done}/{len(broadcasts)}] {manifest[bid]['name'][:50]} -> {status}")
    except KeyboardInterrupt:
        print("\nStopped. Run again to resume.")
    finally:
        write_csv(csv_path, manifest)
        print(f"\nWrote {csv_path}")
        failed = [b for b, r in manifest.items() if r.get("error")]
        if failed:
            print(f"{len(failed)} had errors (see the 'error' column). Re-run to retry them.")


if __name__ == "__main__":
    main()
