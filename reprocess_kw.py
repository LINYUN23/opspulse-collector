#!/usr/bin/env python3
"""从已完成的 6 个 spTargeting 报表重新构建关键词（含自动投放定位）并落盘"""
import gzip
import json
import sys

import collectors_ads as ca

PID = 3761562131133727
REPORTS = [
    ("2026-11-20", "e762dbf7-12b0-4dd3-b378-2e2babe10553"),
    ("2026-11-21", "00021172-aa29-4a46-ad30-de622b76fb16"),
    ("2026-11-22", "093e540d-ae12-41f3-a00b-4f2376fe33a0"),
    ("2026-11-23", "6d8a9cef-c3ee-45f8-bc05-2a6b034587c0"),
    ("2026-11-24", "76b56d24-228e-436c-9deb-79c255aceccd"),
    ("2026-11-25", "d16b8261-e48b-4639-a4bd-c6ace1e93807"),
]


def fetch_rows(rid):
    pr = ca.ads_request("GET", "/reporting/reports/%s" % rid, profile_id=PID)
    d = pr.json()
    url = d.get("url") or d.get("location") or d.get("fileLocation") or d.get("downloadUrl")
    dr = ca.SESSION.get(url, timeout=120)
    raw = dr.content
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    obj = json.loads(raw.decode())
    if isinstance(obj, dict):
        return obj.get("reportData") or obj.get("rows") or []
    return obj


def main():
    ca._ENV = ca.load_env()
    total = 0
    for ds, rid in REPORTS:
        rows = fetch_rows(rid)
        recs = [x for x in (ca.build_keyword(r, PID) for r in rows) if x]
        path, n = ca._append("ads_keywords", recs)
        total += n
        print("[OK] %s rows=%d built=%d -> %s" % (ds, len(rows), n, path))
    print("[DONE] total built=%d" % total)
    return 0


if __name__ == "__main__":
    sys.exit(main())
