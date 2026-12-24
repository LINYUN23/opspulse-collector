#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""修正后补建报表 + 统一轮询下载（v3，7 天 SUMMARY）"""
import json, time, gzip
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

from datetime import datetime, timedelta, timezone
end = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
start = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")

CT = "application/vnd.createasyncreportrequest.v3+json"

# 已创建
ids = {}
try:
    ids.update(json.load(open(OUT + "/_report_ids.json")))       # spSearchTerm
except Exception:
    pass
try:
    ids.update(json.load(open(OUT + "/_report_ids2.json")))      # placement
except Exception:
    pass

# 补建（按 API 自描述的 Allowed columns）
NEW = {
    "rep_sp_campaigns_7d": {
        "adProduct": "SPONSORED_PRODUCTS", "groupBy": ["campaign"],
        "columns": ["impressions","clicks","cost","costPerClick","clickThroughRate","campaignId",
                    "campaignName","campaignStatus","campaignBudgetAmount","campaignBudgetType",
                    "campaignBiddingStrategy","sales14d","purchases14d","unitsSoldClicks14d",
                    "acosClicks14d","roasClicks14d","startDate","endDate"],
        "reportTypeId": "spCampaigns", "timeUnit": "SUMMARY", "format": "GZIP_JSON"},
    "rep_sp_adgroup_7d": {
        "adProduct": "SPONSORED_PRODUCTS", "groupBy": ["adGroup"],
        "columns": ["adGroupId","adGroupName","adStatus","impressions","clicks","cost",
                    "costPerClick","clickThroughRate","sales14d","purchases14d",
                    "unitsSoldClicks14d","acosClicks14d","roasClicks14d","startDate","endDate"],
        "reportTypeId": "spCampaigns", "timeUnit": "SUMMARY", "format": "GZIP_JSON"},
    "rep_sp_keywords_adgroup_7d": {
        "adProduct": "SPONSORED_PRODUCTS", "groupBy": ["adGroup"],
        "columns": ["adGroupId","adGroupName","keywordId","keyword","matchType","keywordType",
                    "impressions","clicks","cost","costPerClick","clickThroughRate",
                    "sales14d","purchases14d","unitsSoldClicks14d","acosClicks14d",
                    "roasClicks14d","startDate","endDate"],
        "reportTypeId": "spKeywords", "timeUnit": "SUMMARY", "format": "GZIP_JSON"},
    "rep_sp_advproduct_7d": {
        "adProduct": "SPONSORED_PRODUCTS", "groupBy": ["advertiser"],
        "columns": ["campaignId","campaignName","adGroupId","adGroupName","adId","advertisedAsin",
                    "advertisedSku","campaignStatus","impressions","clicks","cost","costPerClick",
                    "clickThroughRate","sales14d","purchases14d","unitsSoldClicks14d",
                    "acosClicks14d","roasClicks14d","startDate","endDate"],
        "reportTypeId": "spAdvertisedProduct", "timeUnit": "SUMMARY", "format": "GZIP_JSON"},
    "rep_sp_purchased_7d": {
        "adProduct": "SPONSORED_PRODUCTS", "groupBy": ["asin"],
        "columns": ["campaignId","campaignName","adGroupId","adGroupName","advertisedAsin",
                    "advertisedSku","purchasedAsin","keywordId","keyword","keywordType","matchType",
                    "targeting","targetingExpression","marketplaceId",
                    "unitsSoldClicks14d","unitsSoldOtherSku14d","sales14d","salesOtherSku14d",
                    "purchases14d","purchasesOtherSku14d","startDate","endDate"],
        "reportTypeId": "spPurchasedProduct", "timeUnit": "SUMMARY", "format": "GZIP_JSON"},
    "rep_sp_searchterm_targeting_7d": {
        "adProduct": "SPONSORED_PRODUCTS", "groupBy": ["searchTerm"],
        "columns": ["searchTerm","campaignId","campaignName","adGroupId","adGroupName",
                    "targeting","targetingExpression","keywordType","impressions","clicks","cost",
                    "costPerClick","clickThroughRate","sales14d","purchases14d",
                    "acosClicks14d","roasClicks14d","startDate","endDate"],
        "reportTypeId": "spSearchTerm", "timeUnit": "SUMMARY", "format": "GZIP_JSON",
        "filters": [{"field": "keywordType", "values": ["TARGETING_EXPRESSION", "TARGETING_EXPRESSION_PREDEFINED"]}]},
}

for name, cfg in NEW.items():
    try:
        r = req("POST", "/reporting/reports",
                body={"name": "ops-" + name, "startDate": start, "endDate": end,
                      "configuration": cfg}, ct=CT, accept=CT)
        if r.status_code in (200, 202):
            ids[name] = r.json().get("reportId")
            print("[CREATED] %s -> %s" % (name, ids[name]))
        else:
            print("[FAIL] %s HTTP %s %s" % (name, r.status_code, r.text[:400]))
    except Exception as e:
        print("[FAIL] %s %s" % (name, e))

json.dump(ids, open(OUT + "/_all_report_ids.json", "w"))
print("总报表数:", len(ids))

# ---- 统一轮询下载 ----
import os
os.makedirs(OUT, exist_ok=True)
pending = dict(ids)
for attempt in range(60):  # 最长 30 分钟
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
                    obj = json.loads(raw.decode("utf-8"))
                    if isinstance(obj, dict):
                        rows = obj.get("reportData") or obj.get("rows") or []
                    else:
                        rows = obj
                    with open(OUT + "/" + name + ".json", "w") as f:
                        json.dump(rows, f, ensure_ascii=False)
                    print("[DONE] %s rows=%d" % (name, len(rows)))
                    del pending[name]
        elif st in ("FAILED", "CANCELLED"):
            print("[DEAD] %s %s %s" % (name, st, d.get("failureReason") or ""))
            del pending[name]
    if not pending:
        print("ALL REPORTS DONE")
        break
    time.sleep(30)
else:
    print("TIMEOUT remaining:", list(pending))
