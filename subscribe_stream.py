#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Marketing Stream v2 订阅：POST /adsApi/v1/create/streamSubscriptions（S3+队列成对目的地）"""
import json, os, time
import requests

BASE = "https://advertising-api.amazon.com"
ENV_PATH = "/opt/opspulse/collector/.env"
ACCOUNT = "amzn1.ads-account.g.1tmcgguy28r3g3uex2d3r28k1"  # Global Account ID
DATASETS = ["ads-performance-v1", "ads-converted-product-v1"]
CACHE = "/opt/opspulse/collector/.ads_token_cache.json"

def load_env():
    env = {}
    for line in open(ENV_PATH):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip("\"'")
    return env

env = load_env()

def get_token():
    if os.path.exists(CACHE):
        c = json.load(open(CACHE))
        if time.time() < c.get("exp", 0) - 120:
            return c["token"]
    r = requests.post("https://api.amazon.com/auth/o2/token", data={
        "grant_type": "refresh_token", "refresh_token": env["OPS_LWA_REFRESH_TOKEN"],
        "client_id": env["OPS_LWA_CLIENT_ID"], "client_secret": env["OPS_LWA_CLIENT_SECRET"]}, timeout=30)
    r.raise_for_status()
    tok = r.json()["access_token"]
    json.dump({"token": tok, "exp": time.time() + 3500}, open(CACHE, "w"))
    return tok

dest = json.load(open("/opt/opspulse/collector/.stream_v2_destination.json"))
subs = {}

for ds in DATASETS:
    body = {
        "accessRequestedAccounts": [{"advertiserAccountId": ACCOUNT}],
        "streamSubscriptions": [
            {
                "description": "OpsPulse SBUBU US %s" % ds,
                "destination": {
                    "s3Destination": {
                        "bucketArn": dest["bucketArn"],
                        "notification": {"queueArn": dest["queueArn"]},
                    }
                },
                "configuration": {"dataset": {"datasetId": ds}},
            }
        ],
    }
    r = requests.post(BASE + "/adsApi/v1/create/streamSubscriptions",
                      headers={"Authorization": "Bearer " + get_token(),
                               "Amazon-Ads-ClientId": env["OPS_LWA_CLIENT_ID"],
                               "Content-Type": "application/json"},
                      json=body, timeout=60)
    print("[%s] HTTP %s %s" % (ds, r.status_code, r.text[:400]))
    try:
        d = r.json()
        for item in d.get("success") or []:
            sub = item.get("streamSubscription") or {}
            sid = sub.get("streamSubscriptionId")
            subs[ds] = sid
            print("  ok id=%s status=%s" % (sid, sub.get("status")))
        for item in d.get("error") or []:
            for detail in item.get("errors") or [{}]:
                print("  FAIL code=%s %s" % (detail.get("code"), detail.get("message")))
    except Exception:
        pass

with open("/opt/opspulse/collector/.stream_subscriptions.json", "w") as f:
    json.dump(subs, f, ensure_ascii=False)
print("saved:", subs)
