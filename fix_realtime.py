#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""补齐失败实时端点：sp_targets / sp_neg_targets（Content-Type 小写）+ sb_campaigns（路径探测）"""
import json, requests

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

def get_token():
    r = requests.post("https://api.amazon.com/auth/o2/token", data={
        "grant_type": "refresh_token", "refresh_token": ENV["OPS_LWA_REFRESH_TOKEN"],
        "client_id": ENV["OPS_LWA_CLIENT_ID"], "client_secret": ENV["OPS_LWA_CLIENT_SECRET"]}, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]

def req(method, path, ct=None, accept=None):
    h = {"Authorization": "Bearer " + get_token(),
         "Amazon-Advertising-API-ClientId": ENV["OPS_LWA_CLIENT_ID"],
         "Amazon-Advertising-API-Scope": PROFILE}
    if ct:
        h["Content-Type"] = ct
    if accept:
        h["Accept"] = accept
    return requests.request(method, BASE + path, headers=h, timeout=60)

def save(name, data):
    with open(OUT + "/" + name + ".json", "w") as f:
        json.dump(data, f, ensure_ascii=False)
    if isinstance(data, list):
        print("[OK] %s len=%d" % (name, len(data)))
    elif isinstance(data, dict) and "error" in data:
        print("[ERR] %s %s %s" % (name, data["error"], str(data.get("body"))[:150]))
    else:
        print("[OK] %s keys=%s" % (name, list(data.keys())[:6]))

# 1) sp_targets：Content-Type 必须全小写
for name, ct, path in [
    ("sp_targets", "application/vnd.sptarget.v3+json", "/sp/targets"),
    ("sp_neg_targets", "application/vnd.spnegativetarget.v3+json", "/sp/negativeTargets"),
    ("sp_campaign_neg_kw2", "application/vnd.spcampaignnegativekeyword.v3+json", "/sp/campaignNegativeKeywords"),
]:
    r = req("GET", path, ct=ct, accept=ct)
    save(name, {"error": r.status_code, "body": r.text[:300]} if r.status_code != 200 else r.json())

# 2) sb_campaigns 路径探测
for name, path in [
    ("sb_campaigns_v4", "/sb/v4/campaigns"),
    ("sb_campaigns_v3", "/sb/campaigns"),
    ("sb_campaigns_v2hsa", "/v2/hsa/campaigns"),
]:
    r = req("GET", path, ct="application/vnd.sbcampaignresource.v4+json",
            accept="application/vnd.sbcampaignresource.v4+json")
    print("[PROBE] %s %s -> HTTP %s %s" % (name, path, r.status_code, r.text[:120]))
    if r.status_code == 200:
        save("sb_campaigns", r.json())
        break
