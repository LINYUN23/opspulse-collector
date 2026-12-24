#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""补拉 9 月 Sales&Traffic 日报：区间报告 → 逐日拆行落盘"""
import json, sys, time, urllib.request, gzip
sys.path.insert(0, "/opt/opspulse/collector")
import auth
from collectors import _append

START, END = "2026-09-01T00:00:00Z", "2026-10-01T00:00:00Z"

def pull_range(start, end):
    report = {"reportType": "GET_SALES_AND_TRAFFIC_REPORT",
              "dataStartTime": start, "dataEndTime": end,
              "marketplaceIds": ["ATVPDKIKX0DER"]}
    st, body = auth.sp_post("/reports/2021-06-30/reports", payload=report)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, body[:300]))
    rid = json.loads(body).get("reportId")
    print("reportId:", rid, flush=True)
    url = None
    for _ in range(60):
        time.sleep(10)
        st, body = auth.sp_get("/reports/2021-06-30/reports/%s" % rid)
        if st != 200:
            continue
        r = json.loads(body)
        stt = r.get("processingStatus")
        print("  status:", stt, flush=True)
        if stt == "DONE":
            url = r.get("reportDocumentId")
            break
        if stt in ("CANCELLED", "FATAL"):
            raise RuntimeError("Report %s" % stt)
    if not url:
        raise RuntimeError("报告超时")
    st, body = auth.sp_get("/reports/2021-06-30/documents/%s" % url)
    if st != 200:
        raise RuntimeError("文档 HTTP %s" % st)
    doc = json.loads(body)
    req = urllib.request.Request(doc["url"])
    with urllib.request.urlopen(req, timeout=90) as resp:
        raw = resp.read()
    if doc.get("compressionAlgorithm") == "GZIP":
        raw = gzip.decompress(raw)
    return json.loads(raw.decode("utf-8"))

if __name__ == "__main__":
    data = pull_range(START, END)
    by_date = data.get("salesAndTrafficByDate") or []
    by_asin = data.get("salesAndTrafficByAsin") or []
    asin_map = {}
    for a in by_asin:
        asin_map.setdefault(a.get("date"), []).append(a)
    rows = []
    for bd in by_date:
        d = bd.get("date")
        rows.append({"reportSpecification": data.get("reportSpecification"),
                     "salesAndTrafficByDate": [bd],
                     "salesAndTrafficByAsin": asin_map.get(d, [])})
    p, n = _append("sales", rows)
    print("落盘: %s (%d 行, 覆盖 %s ~ %s)" % (p, n, rows[0]["salesAndTrafficByDate"][0]["date"], rows[-1]["salesAndTrafficByDate"][0]["date"]), flush=True)
