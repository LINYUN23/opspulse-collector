#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""round5: 修 rows 解析 bug，把剩余报表全部下载"""
import json, time, gzip, os
import requests

BASE = "https://advertising-api.amazon.com"
ENV_PATH = "/opt/opspulse/collector/.env"
OUT = "/opt/opspulse/data/ads_all"
PROFILE = "3761562131133727"

def load_env():
    env = {}
    for line in open(ENV_PATH):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip("\"'")
    return env

ENV = load_env()
TOKEN = {"v": None, "exp": 0}

def get_token():
    if TOKEN["v"] and time.time() < TOKEN["exp"] - 60:
        return TOKEN["v"]
    r = requests.post("https://api.amazon.com/auth/o2/token", data={
        "grant_type": "refresh_token", "refresh_token": ENV["OPS_LWA_REFRESH_TOKEN"],
        "client_id": ENV["OPS_LWA_CLIENT_ID"], "client_secret": ENV["OPS_LWA_CLIENT_SECRET"]}, timeout=30)
    r.raise_for_status()
    TOKEN["v"] = r.json()["access_token"]
    TOKEN["exp"] = time.time() + r.json().get("expires_in", 3600)
    return TOKEN["v"]

def req(method, path, body=None, ct=None, accept=None):
    h = {"Authorization": "Bearer " + get_token(),
         "Amazon-Advertising-API-ClientId": ENV["OPS_LWA_CLIENT_ID"],
         "Amazon-Advertising-API-Scope": PROFILE}
    if ct:
        h["Content-Type"] = ct
    if accept:
        h["Accept"] = accept
    return requests.request(method, BASE + path, headers=h, json=body, timeout=60)

def parse_rows(raw):
    obj = json.loads(raw.decode("utf-8"))
    if isinstance(obj, list):
        return obj
    return obj.get("reportData") or obj.get("rows") or []

ids = json.load(open(OUT + "/_all_report_ids.json"))
print("待处理报表:", list(ids.keys()))

pending = {}
for name, rid in ids.items():
    path = OUT + "/" + name + ".json"
    if os.path.exists(path) and os.path.getsize(path) > 2:
        print("[SKIP] %s 已下载" % name)
        continue
    pending[name] = rid

for attempt in range(70):
    for name in list(pending):
        rid = pending[name]
        r = req("GET", "/reporting/reports/" + rid)
        if r.status_code != 200:
            continue
        d = r.json()
        st = d.get("status") or d.get("processingStatus")
        if st == "COMPLETED":
            url = d.get("location") or d.get("url") or d.get("downloadUrl") or d.get("fileLocation")
            if url:
                dr = requests.get(url, timeout=120)
                if dr.status_code == 200:
                    raw = dr.content
                    if raw[:2] == b"\x1f\x8b":
                        raw = gzip.decompress(raw)
                    rows = parse_rows(raw)
                    with open(OUT + "/" + name + ".json", "w") as f:
                        json.dump(rows, f, ensure_ascii=False)
                    print("[DONE] %s rows=%d" % (name, len(rows)))
                    del pending[name]
        elif st in ("FAILED", "CANCELLED"):
            print("[DEAD] %s %s %s" % (name, st, d.get("failureReason") or ""))
            del pending[name]
    if not pending:
        print("ALL DOWNLOADS DONE")
        break
    time.sleep(30)
else:
    print("TIMEOUT remaining:", list(pending))
