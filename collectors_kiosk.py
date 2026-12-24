#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse Data Kiosk 采集器（v2023-11-15，Seller Sales and Traffic 数据集）
- createQuery 提交 GraphQL 查询（近 15 天，按天聚合）
- 轮询 getQuery 至 DONE → getDocument 拿 JSONL → 落盘
- 落盘 /opt/opspulse/data/kiosk/<YYYYMMDD>/<ts>.jsonl
"""
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
import auth

MARKETPLACE = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
DAYS_BACK = 15
POLL_MAX = 40  # 每 5s 轮询，最多 200s


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "kiosk", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def run():
    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=DAYS_BACK)
    q = ('query MyQuery{analytics_salesAndTraffic_2024_04_24{salesAndTrafficByDate('
         'startDate:"%s" endDate:"%s" aggregateBy:DAY '
         'marketplaceIds:["%s"]){startDate endDate marketplaceId '
         'sales{unitsOrdered orderedProductSales{amount currencyCode} totalOrderItems} '
         'traffic{pageViews browserPageViews unitSessionPercentage buyBoxPercentage}}}}'
         % (start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"), MARKETPLACE))
    st, body = auth.sp_post("/dataKiosk/2023-11-15/queries",
                            headers={"content-type": "application/json"},
                            payload=json.dumps({"query": q}))
    if st not in (200, 202):
        print("[FAIL] createQuery HTTP %s: %s" % (st, body[:300]))
        sys.exit(0)
    query_id = (json.loads(body)).get("queryId")
    print("[INFO] queryId=%s 轮询中…" % query_id)
    doc_id = None
    for i in range(POLL_MAX):
        time.sleep(5)
        st2, b2 = auth.sp_get("/dataKiosk/2023-11-15/queries/%s" % query_id)
        if st2 != 200:
            print("[WARN] getQuery HTTP %s: %s" % (st2, b2[:200]))
            continue
        d2 = json.loads(b2)
        status = d2.get("processingStatus")
        if status == "DONE":
            doc_id = d2.get("dataDocumentId")
            break
        if status == "FATAL":
            print("[FAIL] 查询 FATAL: %s" % json.dumps(d2, ensure_ascii=False)[:500])
            sys.exit(0)
    if not doc_id:
        print("[INFO] 查询超时或空数据")
        sys.exit(0)
    st3, b3 = auth.sp_get("/dataKiosk/2023-11-15/documents/%s" % doc_id)
    if st3 != 200:
        print("[FAIL] getDocument HTTP %s: %s" % (st3, b3[:300]))
        sys.exit(0)
    # getDocument 返回的是 S3 预签名 documentUrl，需下载实际 JSONL 内容
    try:
        d3 = json.loads(b3)
        doc_url = d3.get("documentUrl") or ""
    except Exception:
        doc_url = ""
    if not doc_url:
        print("[INFO] 无 documentUrl（空文档/无数据）")
        sys.exit(0)
    import requests
    r = requests.get(doc_url, timeout=90)
    if r.status_code != 200:
        print("[FAIL] 下载文档 HTTP %s" % r.status_code)
        sys.exit(0)
    records = []
    for line in r.text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            records.append(json.loads(line))
        except Exception:
            continue
    if records:
        path, n = _append(records)
        print("[OK] %d 条 -> %s" % (n, path))
        return {"kiosk": "%d 条 -> %s" % (n, path)}
    print("[INFO] 无数据")
    return {"kiosk": "0 条"}


if __name__ == "__main__":
    try:
        for k, v in run().items():
            print("%-12s %s" % (k, v))
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(0)
