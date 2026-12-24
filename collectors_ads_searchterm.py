#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 搜索词级广告采集器（阶段一：SBUBU 自动导入）
Ads API v3 异步报表，最近 7 天 SUMMARY：
- spSearchTerm          -> data/ads_searchterm/YYYYMMDD/<ts>_st.jsonl   （客户搜索词行）
- spAdvertisedProduct   -> data/ads_asin_map/YYYYMMDD/<ts>_ap.jsonl     （adGroup->ASIN 映射行）

与 collectors_ads.py 同一凭证（OPS_LWA_*）同一 profile（SBUBU US）。
幂等：同一天（UTC）已有落盘则跳过，避免重复建报表触发 425 duplicate。
"""
import datetime
import gzip
import json
import os
import sys
import time

import requests

BASE = "https://advertising-api.amazon.com"
TOKEN_URL = "https://api.amazon.com/auth/o2/token"
ENV_PATH = "/opt/opspulse/collector/.env"
DATA_ROOT = "/opt/opspulse/data"
PROFILE = "3761562131133727"  # SBUBU US
CT = "application/vnd.createasyncreportrequest.v3+json"

REPORTS = {
    "st": {  # searchTerm 级
        "rt": "spSearchTerm",
        "group": "searchTerm",
        "cols": ["searchTerm", "campaignId", "campaignName", "adGroupId", "adGroupName",
                 "keywordId", "keyword", "matchType", "impressions", "clicks", "cost",
                 "costPerClick", "clickThroughRate", "sales14d", "purchases14d",
                 "acosClicks14d", "roasClicks14d", "startDate", "endDate"],
        "out": "ads_searchterm",
    },
    "ap": {  # adGroup -> ASIN 映射
        "rt": "spAdvertisedProduct",
        "group": "advertiser",
        "cols": ["adGroupId", "campaignId", "advertisedAsin", "advertisedSku", "impressions",
                 "clicks", "cost", "costPerClick", "clickThroughRate", "sales14d",
                 "purchases14d", "acosClicks14d", "startDate", "endDate"],
        "out": "ads_asin_map",
    },
}


def load_env():
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


ENV = load_env()
TOKEN = {"v": None, "exp": 0}


def get_token():
    if TOKEN["v"] and time.time() < TOKEN["exp"] - 60:
        return TOKEN["v"]
    r = requests.post(TOKEN_URL, data={
        "grant_type": "refresh_token",
        "refresh_token": ENV["OPS_LWA_REFRESH_TOKEN"],
        "client_id": ENV["OPS_LWA_CLIENT_ID"],
        "client_secret": ENV["OPS_LWA_CLIENT_SECRET"]}, timeout=30)
    r.raise_for_status()
    TOKEN["v"] = r.json()["access_token"]
    TOKEN["exp"] = time.time() + r.json().get("expires_in", 3600)
    return TOKEN["v"]


def req(method, path, body=None):
    h = {"Authorization": "Bearer " + get_token(),
         "Amazon-Advertising-API-ClientId": ENV["OPS_LWA_CLIENT_ID"],
         "Amazon-Advertising-API-Scope": PROFILE,
         "Accept": CT}
    if body is not None:
        h["Content-Type"] = CT
    return requests.request(method, BASE + path, headers=h, json=body, timeout=60)


def create_report(rt, group, cols, start, end):
    payload = {"name": "ops-%s-%s-%s" % (rt, group, time.strftime("%Y%m%d%H%M")),
               "startDate": start, "endDate": end,
               "configuration": {"adProduct": "SPONSORED_PRODUCTS",
                                 "groupBy": [group],
                                 "columns": cols,
                                 "reportTypeId": rt,
                                 "timeUnit": "SUMMARY",
                                 "format": "GZIP_JSON"}}
    r = req("POST", "/reporting/reports", body=payload)
    if r.status_code not in (200, 202):
        print("[REPORT-FAIL] %s HTTP %s %s" % (rt, r.status_code, r.text[:200]))
        return None
    rid = r.json().get("reportId")
    print("[REPORT] %s -> %s" % (rt, rid))
    return rid


def poll_report(rid):
    """轮询至 COMPLETED，返回 rows（list[dict]）；失败返回 None"""
    for _ in range(40):
        r = req("GET", "/reporting/reports/" + rid)
        if r.status_code != 200:
            time.sleep(30)
            continue
        d = r.json()
        st = d.get("status") or d.get("processingStatus")
        if st == "COMPLETED":
            url = d.get("location") or d.get("url") or d.get("downloadUrl") or d.get("fileLocation")
            if not url:
                print("[POLL] COMPLETED 但无下载地址")
                return None
            dr = requests.get(url, timeout=120)
            if dr.status_code != 200:
                print("[POLL] 下载失败 HTTP %s" % dr.status_code)
                return None
            raw = dr.content
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            obj = json.loads(raw.decode("utf-8"))
            if isinstance(obj, list):
                return obj
            return obj.get("reportData") or obj.get("rows") or []
        if st in ("FAILED", "CANCELLED"):
            print("[DEAD] %s %s %s" % (rid, st, d.get("failureReason") or ""))
            return None
        time.sleep(30)
    print("[POLL] 超时", rid)
    return None


def main():
    utc_today = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d")
    out_dir = os.path.join(DATA_ROOT, "ads_searchterm", utc_today)
    ap_dir = os.path.join(DATA_ROOT, "ads_asin_map", utc_today)
    done = set()
    if os.path.isdir(out_dir) and any(fn.endswith(".jsonl") for fn in os.listdir(out_dir)):
        done.add("st")
    if os.path.isdir(ap_dir) and any(fn.endswith(".jsonl") for fn in os.listdir(ap_dir)):
        done.add("ap")
    if len(done) == 2:
        print("[SKIP] 今天两份报表均已落盘，跳过")
        return
    print("[PLAN] 需拉取:", sorted(set(REPORTS) - done) or "无")

    end = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    start = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=7)).strftime("%Y-%m-%d")
    os.makedirs(out_dir, exist_ok=True)
    os.makedirs(ap_dir, exist_ok=True)
    ts = time.strftime("%Y%m%d%H%M%S")

    for key, spec in REPORTS.items():
        if key in done:
            print("[SKIP] %s 已落盘" % key)
            continue
        rid = create_report(spec["rt"], spec["group"], spec["cols"], start, end)
        if not rid:
            continue
        rows = poll_report(rid)
        if rows is None:
            continue
        target = os.path.join(DATA_ROOT, spec["out"], utc_today, "%s_%s.jsonl" % (ts, key))
        n = 0
        with open(target, "w", encoding="utf-8") as f:
            for row in rows:
                rec = {"profile_id": PROFILE, "report_date": end, "raw": row}
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                n += 1
        print("[DONE] %s rows=%d -> %s" % (key, n, target))


if __name__ == "__main__":
    main()
