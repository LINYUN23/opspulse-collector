#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""全维度广告数据抓取：实时端点 + v3 异步报表（最近 7 天 SUMMARY）"""
import json, os, sys, time, gzip
import requests

BASE = "https://advertising-api.amazon.com"
ENV_PATH = "/opt/opspulse/collector/.env"
OUT = "/opt/opspulse/data/ads_all"
PROFILE = "3761562131133727"  # US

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

def req(method, path, body=None, ct=None, accept=None, scope=True):
    h = {"Authorization": "Bearer " + get_token(),
         "Amazon-Advertising-API-ClientId": ENV["OPS_LWA_CLIENT_ID"]}
    if scope:
        h["Amazon-Advertising-API-Scope"] = PROFILE
    if ct:
        h["Content-Type"] = ct
    if accept:
        h["Accept"] = accept
    r = requests.request(method, BASE + path, headers=h, json=body, timeout=60)
    return r

def save(name, data):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name + ".json"), "w") as f:
        json.dump(data, f, ensure_ascii=False)
    print("[OK] %s" % name)

# ---------- 实时端点 ----------
LIST_ENDPOINTS = [
    ("sp_adgroups", "POST", "/sp/adGroups/list", "application/vnd.spadgroup.v3+json"),
    ("sp_keywords", "POST", "/sp/keywords/list", "application/vnd.spkeyword.v3+json"),
    ("sp_neg_keywords", "POST", "/sp/negativeKeywords/list", "application/vnd.spnegativekeyword.v3+json"),
    ("sp_campaign_neg_kw", "POST", "/sp/campaignNegativeKeywords/list", "application/vnd.spcampaignnegativekeyword.v3+json"),
    ("sp_targets", "POST", "/sp/targets/list", "application/vnd.sptarget.v3+json"),
    ("sp_neg_targets", "POST", "/sp/negativeTargets/list", "application/vnd.spnegativetarget.v3+json"),
    ("sp_product_ads", "POST", "/sp/productAds/list", "application/vnd.spproductad.v3+json"),
]
for name, method, path, ct in LIST_ENDPOINTS:
    try:
        items, nt = [], None
        ok = False
        for _ in range(50):
            body = {"maxResults": 1000}
            if nt:
                body["nextToken"] = nt
            r = req(method, path, body=body, ct=ct, accept=ct)
            if r.status_code != 200:
                save(name, {"error": r.status_code, "body": r.text[:200]})
                break
            d = r.json()
            items.extend(d.get("items") or d.get("campaigns") or d.get("adGroups") or
                         d.get("keywords") or d.get("negativeKeywords") or d.get("targets") or
                         d.get("negativeTargets") or d.get("productAds") or [])
            nt = d.get("nextToken")
            if not nt:
                ok = True
                break
            time.sleep(0.5)
        if ok:
            save(name, items)
    except Exception as e:
        save(name, {"error": str(e)})

# ---------- 品牌广告/展示广告探测 ----------
for name, method, path, ct in [
    ("sb_campaigns", "POST", "/sb/campaigns/list", "application/vnd.sbcampaignresource.v4+json"),
    ("sd_campaigns", "GET", "/sd/campaigns?startIndex=0&count=100", None),
]:
    try:
        r = req(method, path, ct=ct)
        save(name, {"error": r.status_code, "body": r.text[:200]} if r.status_code != 200 else r.json())
    except Exception as e:
        save(name, {"error": str(e)})

# ---------- v3 异步报表：最近 7 天 SUMMARY ----------
from datetime import datetime, timedelta, timezone
end = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
start = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")

REPORTS = {
    "rep_spAdGroups": ("spAdGroups", "adGroup",
        ["adGroupId","adGroupName","campaignId","campaignName","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","unitsSoldClicks14d","acosClicks14d","roasClicks14d"]),
    "rep_spKeywords": ("spKeywords", "keyword",
        ["keywordId","keyword","matchType","keywordType","campaignId","campaignName","adGroupId","adGroupName","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d","roasClicks14d"]),
    "rep_spProductAds": ("spProductAds", "advertiser",
        ["campaignId","campaignName","adGroupId","adGroupName","adId","asin","sku","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d"]),
    "rep_spTargets": ("spTargets", "targeting",
        ["targetingId","targetingExpression","targetingText","targetingType","campaignId","campaignName","adGroupId","adGroupName","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d"]),
    "rep_spSearchTerm": ("spSearchTerm", "searchTerm",
        ["searchTerm","campaignId","campaignName","adGroupId","adGroupName","keywordId","keyword","matchType","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d","roasClicks14d"]),
    "rep_spAdvertisedProduct": ("spAdvertisedProduct", "advertiser",
        ["adGroupId","campaignId","asin","advertisedSku","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d"]),
    "rep_spPurchasedProduct": ("spPurchasedProduct", "advertiser",
        ["adGroupId","campaignId","asin","purchasedAsin","purchasedSku","impressions","clicks","cost","sales14d","purchases14d","unitsSoldClicks14d"]),
    "rep_spCampaignsByTargeting": ("spCampaignsByTargetingExpression", "targetingExpression",
        ["campaignId","campaignName","targetingExpression","targetingText","targetingType","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d"]),
    "rep_spPlacement": ("spPlacement", "placement",
        ["campaignId","campaignName","placement","impressions","clicks","cost","costPerClick","clickThroughRate","sales14d","purchases14d","acosClicks14d"]),
}

report_ids = {}
for name, (rt, group, cols) in REPORTS.items():
    try:
        payload = {"name": "ops-%s-7d" % name, "startDate": start, "endDate": end,
                   "configuration": {"adProduct": "SPONSORED_PRODUCTS", "groupBy": [group],
                                     "columns": cols, "reportTypeId": rt, "timeUnit": "SUMMARY",
                                     "format": "GZIP_JSON"}}
        r = req("POST", "/reporting/reports", body=payload,
                ct="application/vnd.createasyncreportrequest.v3+json",
                accept="application/vnd.createasyncreportrequest.v3+json")
        if r.status_code in (200, 202):
            report_ids[name] = r.json().get("reportId")
            print("[REPORT] %s -> %s" % (name, report_ids[name]))
        else:
            print("[REPORT-FAIL] %s HTTP %s %s" % (name, r.status_code, r.text[:150]))
    except Exception as e:
        print("[REPORT-FAIL] %s %s" % (name, e))

save("_report_ids", report_ids)
print("DONE created %d reports" % len(report_ids))
