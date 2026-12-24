#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 退货分析采集器（P3 / 契约 §4）
Reports API 异步三步：
  1) POST /reports/2021-06-30/reports 建 GET_FBA_FULFILLMENT_CUSTOMER_RETURNS_DATA 报告
  2) 轮询 GET /reports/{reportId} 至 processingStatus=DONE（IN_QUEUE/IN_PROGRESS 每 60s，上限 15 分钟）
  3) GET /documents/{reportDocumentId} 取预签名 URL（5 分钟过期），GZIP 解压后按表头映射解析 TSV
落盘：/opt/opspulse/data/returns/<YYYYMMDD>/<ts>.jsonl（UTC 日期）
只读使用 auth.sp_post / auth.sp_get（env="na"）；不修改任何共享采集器/同步器。
"""
import gzip
import json
import os
import sys
import time
import traceback
import urllib.request
from datetime import datetime, timedelta, timezone

import auth
import store_creds

MARKETPLACE_US = "ATVPDKIKX0DER"
REPORT_TYPE = "GET_FBA_FULFILLMENT_CUSTOMER_RETURNS_DATA"
DATA_ROOT = "/opt/opspulse/data"

# 多店铺上下文
_CURRENT_STORE = 1

# 契约 §4.1：表头连字符名（官方原名，勿自造驼峰）-> 记录键（对应 §4.2 表列）
COLUMN_MAP = {
    "return-date": "return_date",
    "order-id": "order_id",
    "sku": "sku",
    "asin": "asin",
    "fnsku": "fnsku",
    "product-name": "product_name",
    "quantity": "quantity",
    "fulfillment-center-id": "fulfillment_center_id",
    "detailed-disposition": "detailed_disposition",
    "reason": "reason",
    "status": "status",
    "license-plate-number": "license_plate_number",
    "customer-comments": "customer_comments",
}
# 落盘记录保留的全部键（表头缺失的列填空；不新增官方未给出的列）
RECORD_KEYS = list(COLUMN_MAP.values())


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "returns", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            r["_store_id"] = _CURRENT_STORE
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def _create_report(start_s, end_s):
    body = {
        "reportType": REPORT_TYPE,
        "marketplaceIds": [MARKETPLACE_US],
        "dataStartTime": start_s,
        "dataEndTime": end_s,
    }
    st, resp = auth.sp_post("/reports/2021-06-30/reports", payload=body)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, resp[:300]))
    rid = json.loads(resp).get("reportId")
    if not rid:
        raise RuntimeError("CreateReport 响应缺少 reportId: %s" % resp[:300])
    return rid


def _poll_report(rid):
    """轮询至 DONE；每 60s 一次，上限 15 分钟。
    返回 reportDocumentId；CANCELLED/FATAL 如实记录后返回 None；超时返回 None。"""
    max_rounds = 15  # 15 * 60s = 15 分钟
    for round_no in range(1, max_rounds + 1):
        st, resp = auth.sp_get("/reports/2021-06-30/reports/%s" % rid)
        if st != 200:
            print("[WARN] getReport HTTP %s（第 %d/%d 次轮询）: %s" % (st, round_no, max_rounds, resp[:200]))
            time.sleep(60)
            continue
        r = json.loads(resp)
        status = r.get("processingStatus")
        if status == "DONE":
            doc_id = r.get("reportDocumentId")
            if not doc_id:
                raise RuntimeError("报告 DONE 但缺少 reportDocumentId: %s" % resp[:300])
            return doc_id
        if status in ("CANCELLED", "FATAL"):
            # 如实记录，不伪装成功
            print("[WARN] 报告 %s 状态=%s（reportId=%s，reportResult=%s）"
                  % (rid, status, rid, str(r.get("reportResult"))[:200]))
            return None
        # IN_QUEUE / IN_PROGRESS / 其它中间态：等待下一轮
        print("[INFO] 报告 %s 状态=%s（第 %d/%d 次轮询）" % (rid, status, round_no, max_rounds))
        time.sleep(60)
    print("[WARN] 报告 %s 轮询超时（15 分钟未 DONE）" % rid)
    return None


def _download_report(doc_id):
    st, resp = auth.sp_get("/reports/2021-06-30/documents/%s" % doc_id)
    if st != 200:
        raise RuntimeError("getReportDocument HTTP %s: %s" % (st, resp[:300]))
    doc = json.loads(resp)
    url = doc.get("url")
    if not url:
        raise RuntimeError("报告文档响应缺少 url: %s" % resp[:300])
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=60) as http_resp:
        raw = http_resp.read()
    if doc.get("compressionAlgorithm") == "GZIP" or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return raw


def _parse_tsv(raw):
    text = raw.decode("utf-8", "replace").replace("\ufeff", "")
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if not lines:
        return []
    header = [h.strip() for h in lines[0].split("\t")]
    idx = {name: i for i, name in enumerate(header)}
    out = []
    for ln in lines[1:]:
        cells = ln.split("\t")
        if len(cells) < len(header):
            cells += [""] * (len(header) - len(cells))
        rec = {key: "" for key in RECORD_KEYS}
        for header_name, key in COLUMN_MAP.items():
            i = idx.get(header_name)
            rec[key] = cells[i].strip() if i is not None and i < len(cells) else ""
        # 表头未提供的列保持空串；不自行造列。整行无订单号且无 SKU 视为空行跳过。
        if not rec["order_id"] and not rec["sku"]:
            continue
        out.append(rec)
    return out


def run_store(days_back=1):
    """days_back=1（默认，契约 §4）：昨日 UTC 00:00 ~ 今日 UTC 00:00。
    可选传 N 天用于一次性回灌/首跑验证；cron 始终使用默认 1 天。"""
    now = datetime.now(timezone.utc)
    end = now.replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=days_back)
    start_s = start.isoformat().replace("+00:00", "Z")
    end_s = end.isoformat().replace("+00:00", "Z")
    print("[INFO] 退货报告区间 %s ~ %s" % (start_s, end_s))

    rid = _create_report(start_s, end_s)
    print("[INFO] reportId=%s" % rid)
    doc_id = _poll_report(rid)
    if not doc_id:
        print("[WARN] 本次未取得可用报告文档（FATAL/取消/超时），不写数据")
        return {"returns": "0 条（报告未 DONE）"}

    raw = _download_report(doc_id)
    records = _parse_tsv(raw)
    if not records:
        print("[INFO] 报告内容为空（该区间无退货记录）")
        return {"returns": "0 条（TSV 空）"}

    path, n = _append(records)
    print("[OK] %d 条 -> %s" % (n, path))
    return {"returns": "%d 条 -> %s" % (n, path)}


def main():
    global _CURRENT_STORE
    days = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    stores = store_creds.list_active_stores("spapi")
    print("[INFO] active 店铺 %d 家：%s" % (len(stores), stores), flush=True)
    ok, fail = 0, 0
    for store_id in stores:
        _CURRENT_STORE = store_id
        try:
            auth.set_store_context(store_id)
            print("[INFO] === 店铺 %s 退货采集（%s 天）===" % (store_id, days), flush=True)
            for k, v in run_store(days).items():
                print("%-12s %s" % (k, v))
            ok += 1
        except Exception as e:
            fail += 1
            print("[WARN] 店铺 %s 退货采集失败：%s" % (store_id, e), flush=True)
            traceback.print_exc()
        finally:
            try:
                auth.clear_store_context()
            except Exception:
                pass
    print("[DONE] 退货采集结束：成功 %d，失败 %d" % (ok, fail), flush=True)


if __name__ == "__main__":
    main()
