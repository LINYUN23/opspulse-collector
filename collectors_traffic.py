#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse Sales and Traffic by SKU 采集器（GET_SALES_AND_TRAFFIC_REPORT，asinGranularity=CHILD）
- 该报告 byAsin 段只按「请求区间」聚合，不做 ASIN×日拆分，因此必须一天一报才能拿到逐日明细
- 日口径按「站点本地时区」（US=America/Los_Angeles，即亚马逊后台 PT），请求该本地自然日
  0 点对应的 UTC 窗口；day 标签为本地日期，非 UTC 日期
- 逐日：createReport → 轮询 DONE → 下载 JSON → 解析 salesAndTrafficByAsin → 落盘
- 落盘 /opt/opspulse/data/traffic/<本地YYYYMMDD>/<ts>.jsonl（每行一个 ASIN-日记录，含 day 字段）
用法：
  python3 collectors_traffic.py         # 默认 1 天（本地昨日）
  python3 collectors_traffic.py 60      # 回灌近 60 天（逐日请求，约 30-60s/天）
"""
import gzip
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import auth
import store_creds

MARKETPLACE = "ATVPDKIKX0DER"
REPORT_TYPE = "GET_SALES_AND_TRAFFIC_REPORT"
DATA_ROOT = "/opt/opspulse/data"
POLL_MAX = 40      # 40 * 10s = 400s/天
POLL_INTERVAL = 10

# 店铺站点时区（当前仅 US；多店/JP 时按 store_id 扩展）
STORE_TZ = {1: "America/Los_Angeles"}
DEFAULT_TZ = "America/Los_Angeles"

# 多店铺上下文
_CURRENT_STORE = 1


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records, day_dir):
    d = os.path.join(DATA_ROOT, "traffic", day_dir)
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            r["_store_id"] = _CURRENT_STORE
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def _local_window(local_day_str, tzname):
    """本地自然日 0 点 -> 该窗口的 UTC 起止（自动处理夏令时）"""
    z = ZoneInfo(tzname)
    local_start = datetime.fromisoformat(local_day_str + "T00:00:00").replace(tzinfo=z)
    start_utc = local_start.astimezone(timezone.utc)
    end_utc = start_utc + timedelta(days=1)
    return start_utc, end_utc


def _create_report(day_start, day_end):
    body = {
        "reportType": REPORT_TYPE,
        "marketplaceIds": [MARKETPLACE],
        "reportOptions": {"dateGranularity": "DAY", "asinGranularity": "CHILD"},
        "dataStartTime": day_start.isoformat().replace("+00:00", "Z"),
        "dataEndTime": day_end.isoformat().replace("+00:00", "Z"),
    }
    st, resp = auth.sp_post("/reports/2021-06-30/reports", payload=body)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, resp[:300]))
    rid = json.loads(resp).get("reportId")
    if not rid:
        raise RuntimeError("CreateReport 响应缺 reportId: %s" % resp[:300])
    return rid


def _poll(rid):
    for i in range(POLL_MAX):
        time.sleep(POLL_INTERVAL)
        st, b = auth.sp_get("/reports/2021-06-30/reports/%s" % rid)
        if st != 200:
            continue
        r = json.loads(b)
        s = r.get("processingStatus")
        if s == "DONE":
            return r.get("reportDocumentId")
        if s in ("CANCELLED", "FATAL"):
            print("[WARN] 报告 %s 状态=%s（%s）" % (rid, s, str(r.get("reportResult"))[:200]))
            return None
    return None


def _download(doc_id):
    st, b = auth.sp_get("/reports/2021-06-30/documents/%s" % doc_id)
    if st != 200:
        raise RuntimeError("getReportDocument HTTP %s: %s" % (st, b[:300]))
    doc = json.loads(b)
    url = doc.get("url")
    if not url:
        raise RuntimeError("报告文档响应缺 url")
    with urllib.request.urlopen(urllib.request.Request(url), timeout=90) as r:
        raw = r.read()
    if doc.get("compressionAlgorithm") == "GZIP" or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return raw


def _parse(raw, day):
    text = raw.decode("utf-8", "replace").replace("\ufeff", "")
    try:
        obj = json.loads(text)
    except Exception:
        return []
    by_asin = obj.get("salesAndTrafficByAsin") or []
    out = []
    for e in by_asin:
        asin = e.get("childAsin") or e.get("parentAsin") or ""
        if not asin:
            continue
        sales = e.get("salesByAsin") or {}
        traffic = e.get("trafficByAsin") or {}
        amount = (sales.get("orderedProductSales") or {}).get("amount")
        out.append({
            "day": day,
            "asin": asin,
            "units_ordered": sales.get("unitsOrdered"),
            "ordered_product_sales": amount,
            "total_order_items": sales.get("totalOrderItems"),
            "sessions": traffic.get("sessions"),
            "page_views": traffic.get("pageViews"),
            "buybox_pct": traffic.get("buyBoxPercentage"),
            "unit_session_pct": traffic.get("unitSessionPercentage"),
            "browser_sessions": traffic.get("browserSessions"),
            "browser_page_views": traffic.get("browserPageViews"),
            "mobile_app_sessions": traffic.get("mobileAppSessions"),
            "mobile_app_page_views": traffic.get("mobileAppPageViews"),
        })
    return out


def run_store(days=1, sleep_between=10, tzname=DEFAULT_TZ):
    z = ZoneInfo(tzname)
    today_local = datetime.now(timezone.utc).astimezone(z).date()
    total_records = 0
    total_days = 0
    for offset in range(1, days + 1):
        local_date = today_local - timedelta(days=offset)
        ds = local_date.strftime("%Y-%m-%d")
        day_dir = local_date.strftime("%Y%m%d")
        start_utc, end_utc = _local_window(ds, tzname)
        print("[INFO] %s 开始（%s ~ %s）" % (ds, start_utc.isoformat(), end_utc.isoformat()))
        try:
            rid = _create_report(start_utc, end_utc)
            doc_id = _poll(rid)
            if not doc_id:
                print("[WARN] %s 报告未 DONE，跳过" % ds)
                time.sleep(60)
                continue
            records = _parse(_download(doc_id), ds)
            if records:
                path, n = _append(records, day_dir)
                total_records += n
                total_days += 1
                print("[OK] %s: %d 个 ASIN -> %s" % (ds, n, path))
            else:
                print("[INFO] %s 无 ASIN 数据（空报告）" % ds)
        except Exception as e:
            # 429 等限流：auth 已按 Retry-After 重试 4 次，仍失败则等 60s 再进下一天
            print("[FAIL] %s 采集异常: %s" % (ds, e))
            time.sleep(60)
        time.sleep(sleep_between)
    print("[DONE] 共 %d 天 / %d 条记录" % (total_days, total_records))
    return {"traffic": "%d 天 / %d 条" % (total_days, total_records)}


def main():
    global _CURRENT_STORE
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    sleep_between = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    stores = store_creds.list_active_stores("spapi")
    print("[INFO] active 店铺 %d 家：%s" % (len(stores), stores), flush=True)
    ok, fail = 0, 0
    for store_id in stores:
        _CURRENT_STORE = store_id
        tzname = STORE_TZ.get(store_id, DEFAULT_TZ)
        try:
            auth.set_store_context(store_id)
            print("[INFO] === 店铺 %s 流量采集（%s 天，tz=%s）===" % (store_id, days, tzname), flush=True)
            for k, v in run_store(days, sleep_between, tzname).items():
                print("%-12s %s" % (k, v))
            ok += 1
        except Exception as e:
            fail += 1
            print("[WARN] 店铺 %s 流量采集失败：%s" % (store_id, e), flush=True)
            import traceback
            traceback.print_exc()
        finally:
            try:
                auth.clear_store_context()
            except Exception:
                pass
    print("[DONE] 流量采集结束：成功 %d，失败 %d" % (ok, fail), flush=True)


if __name__ == "__main__":
    main()
