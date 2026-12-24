#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""round3: 修正 spKeywords / spSearchTerm(targeting) 并轮询全部报表"""
import json, time, gzip, os
import requests

BASE = "https://advertising-api.amazon.com"
ENV_PATH = "/opt/opspulse/collector/.env"
OUT = "/opt/opspulse/data/ads_all"
PROFILE = "3761562131133727"
CT = "application/vnd.createasyncreportrequest.v3+json"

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

ids = json.load(open(OUT + "/_all_report_ids.json")) if os.path.exists(OUT + "/_all_report_ids.json") else {}

# 1) 探 spKeywords 完整 Allowed
r = req("POST", "/reporting/reports",
        body={"name": "probe_kw", "startDate": start, "endDate": end,
              "configuration": {"adProduct": "SPONSORED_PRODUCTS", "groupBy": ["adGroup"],
                                "columns": ["impressions"], "reportTypeId": "spKeywords",
                                "timeUnit": "SUMMARY", "format": "GZIP_JSON"}}, ct=CT, accept=CT)
print("[PROBE spKeywords]", r.status_code, r.text[:200])
import re
m = re.search(r"Allowed values: \((.*?)\)", r.text)
kw_allowed = m.group(1).split(", ") if m else []
print("kw_allowed:", kw_allowed)

# 选列：从 allowed 里挑
pick = ["keywordId", "keyword", "matchType", "adGroupId", "adGroupName",
        "impressions", "clicks", "cost", "attributedSales14d", "attributedUnitsOrdered14d",
        "startDate", "endDate"]
kw_cols = [c for c in pick if c in kw_allowed]
kw_cols += ["keywordId", "keyword", "matchType"]  # 确保核心维度在（若已含则去重）
kw_cols = list(dict.fromkeys(c for c in kw_cols if c in kw_allowed))
print("kw_cols:", kw_cols)

if kw_cols:
    r = req("POST", "/reporting/reports",
            body={"name": "ops-rep_sp_keywords_adgroup_7d", "startDate": start, "endDate": end,
                  "configuration": {"adProduct": "SPONSORED_PRODUCTS", "groupBy": ["adGroup"],
                                    "columns": kw_cols, "reportTypeId": "spKeywords",
                                    "timeUnit": "SUMMARY", "format": "GZIP_JSON"}}, ct=CT, accept=CT)
    print("[KEYWORDS]", r.status_code, r.text[:200])
    if r.status_code in (200, 202):
        ids["rep_sp_keywords_adgroup_7d"] = r.json().get("reportId")

# 2) spSearchTerm targeting（targeting 替代 targetingExpression）
r = req("POST", "/reporting/reports",
        body={"name": "ops-rep_sp_searchterm_targeting_7d", "startDate": start, "endDate": end,
              "configuration": {"adProduct": "SPONSORED_PRODUCTS", "groupBy": ["searchTerm"],
                                "columns": ["searchTerm", "campaignId", "campaignName",
                                            "adGroupId", "adGroupName", "targeting",
                                            "keywordType", "impressions", "clicks", "cost",
                                            "costPerClick", "clickThroughRate",
                                            "sales14d", "purchases14d", "acosClicks14d",
                                            "roasClicks14d", "startDate", "endDate"],
                                "reportTypeId": "spSearchTerm", "timeUnit": "SUMMARY",
                                "format": "GZIP_JSON",
                                "filters": [{"field": "keywordType",
                                             "values": ["TARGETING_EXPRESSION",
                                                        "TARGETING_EXPRESSION_PREDEFINED"]}]}},
        ct=CT, accept=CT)
print("[SEARCHTERM-TARGET]", r.status_code, r.text[:200])
if r.status_code in (200, 202):
    ids["rep_sp_searchterm_targeting_7d"] = r.json().get("reportId")

json.dump(ids, open(OUT + "/_all_report_ids.json", "w"))
print("总报表数:", len(ids))

# 3) 轮询全部
os.makedirs(OUT, exist_ok=True)
pending = dict(ids)
for attempt in range(60):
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
                    rows = obj.get("reportData") or obj.get("rows") or obj if isinstance(obj, (list,)) else []
                    if isinstance(obj, dict):
                        rows = obj.get("reportData") or obj.get("rows") or []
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
