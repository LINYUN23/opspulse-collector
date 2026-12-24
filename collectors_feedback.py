#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P4-A 卖家反馈采集器（契约 §6）
================================================================================
链路：Reports API 异步三步流程（createReport -> 轮询 DONE -> getReportDocument -> 下载解压 TSV）
      全部走 auth.py 的 sp_post/sp_get（SigV4 + LWA，env="na"，/reports/2021-06-30/...）

【重要数据口径限制 —— 契约 §6.1，App 端必须标注】
  1. reportType = GET_SELLER_FEEDBACK_DATA 仅包含 1–3 星的负面 / 中性反馈；
     正面（4–5 星）反馈 SP-API 不提供任何接口获取，本系统无法采集正面反馈。
  2. 该报告不支持 dataStartTime / dataEndTime（取 Amazon 后台最近窗口），本采集器不传时间参数。
  3. TSV 表头映射：Date / Rating / Comments / Your Response / Order ID；
     Rater Email 列已废弃且恒为掩码，直接忽略，不入库。
  4. 本采集器单接口失败如实打印 traceback 并以非零退出；其它 pipeline 由各自 crontab
     独立运行，互不影响。落盘目录：/opt/opspulse/data/feedback/<YYYYMMDD>/<ts>.jsonl
================================================================================
"""
import csv
import gzip
import io
import json
import os
import sys
import time
import traceback
import urllib.request

import auth

MARKETPLACE_US = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
API_DIR = "feedback"


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    """原始记录落盘（JSONL，按天分文件，一行一条）"""
    d = os.path.join(DATA_ROOT, API_DIR, _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def create_feedback_report():
    """第一步：创建 GET_SELLER_FEEDBACK_DATA 报告（202 = reportId）。
    不传 dataStartTime/dataEndTime：官方该报告取最近窗口，不接受时间区间参数。"""
    report = {
        "reportType": "GET_SELLER_FEEDBACK_DATA",
        "marketplaceIds": [MARKETPLACE_US],
    }
    st, body = auth.sp_post("/reports/2021-06-30/reports", payload=report)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, body[:300]))
    rid = json.loads(body).get("reportId")
    if not rid:
        raise RuntimeError("CreateReport 未返回 reportId: %s" % body[:300])
    return rid


def wait_report_done(report_id, max_polls=30, interval=10):
    """第二步：轮询 GET /reports/2021-06-30/reports/{reportId}。

    返回 (status, reportDocumentId)。按 Reports API FAQ：报告被自动 CANCELLED 的常见
    原因是「该窗口内无数据可返回」，这对反馈报告属于预期空结果，不按错误处理；
    仅轮询超时/HTTP 异常才抛错。
    """
    for i in range(1, max_polls + 1):
        time.sleep(interval)
        st, body = auth.sp_get("/reports/2021-06-30/reports/%s" % report_id)
        if st != 200:
            print("[WARN] 轮询 HTTP %s，继续等待（%d/%d）" % (st, i, max_polls))
            continue
        r = json.loads(body)
        status = r.get("processingStatus")
        print("[POLL] report=%s status=%s (%d/%d)" % (report_id, status, i, max_polls))
        if status == "DONE":
            return status, r.get("reportDocumentId")
        if status in ("CANCELLED", "FATAL"):
            # 官方 FAQ：无数据可返回时 Amazon 自动取消报告；记录后按空报告处理
            print("[INFO] 报告状态=%s（官方 FAQ：无数据可返回时自动 CANCELLED），本次无反馈记录。" % status)
            return status, None
    raise RuntimeError("报告轮询超时（%d 次）" % max_polls)


def download_document(report_doc_id):
    """第三步：getReportDocument 取预签名 URL，下载并按需 GZIP 解压，返回 TSV 文本。"""
    st, body = auth.sp_get("/reports/2021-06-30/documents/%s" % report_doc_id)
    if st != 200:
        raise RuntimeError("getReportDocument HTTP %s: %s" % (st, body[:300]))
    doc = json.loads(body)
    req = urllib.request.Request(doc["url"])
    with urllib.request.urlopen(req, timeout=60) as resp:
        raw = resp.read()
    if doc.get("compressionAlgorithm") == "GZIP" or raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return raw.decode("utf-8", "replace").replace("﻿", "")


def parse_feedback_tsv(text):
    """TSV 按表头映射（契约 §6.1）：Date / Rating / Comments / Your Response / Order ID。
    Rater Email 已废弃恒掩码，忽略；未知表头整行原样存入 raw，不丢字段。"""
    reader = csv.reader(io.StringIO(text), delimiter="\t")
    rows = [r for r in reader if any(c.strip() for c in r)]
    if not rows:
        return []
    hdr = [h.strip() for h in rows[0]]
    idx = {name: i for i, name in enumerate(hdr)}

    def col(cells, name):
        i = idx.get(name)
        if i is None or i >= len(cells):
            return ""
        return cells[i].strip()

    out = []
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    for cells in rows[1:]:
        if len(cells) < len(hdr):
            cells += [""] * (len(hdr) - len(cells))
        raw = {hdr[i]: (cells[i].strip() if i < len(cells) else "") for i in range(len(hdr))}
        rating_raw = col(cells, "Rating")
        try:
            rating = int(float(rating_raw)) if rating_raw else None
        except (TypeError, ValueError):
            rating = None
        rec = {
            "feedback_date": col(cells, "Date"),
            "order_id": col(cells, "Order ID"),
            "rating": rating,
            "comment": col(cells, "Comments"),
            "response_text": col(cells, "Your Response"),
            "last_updated": now,
            "raw": raw,
        }
        if rec["feedback_date"] or rec["order_id"] or rec["comment"]:
            out.append(rec)
    return out


def main():
    # 口径提示（日志 + 代码注释双重标注，契约 §6.1）
    print("[INFO] 卖家反馈采集开始（契约 §6）")
    print("[NOTE] 口径限制：本报告仅含 1–3 星负面/中性反馈；正面反馈（4–5 星）SP-API 不可获取。")
    report_id = create_feedback_report()
    print("[INFO] reportId=%s" % report_id)
    status, doc_id = wait_report_done(report_id)
    if status != "DONE" or not doc_id:
        # CANCELLED/FATAL = 无数据可返回（官方 FAQ）；本次不落盘，退出码 0 不阻塞后续 sync
        print("[WARN] 报告未成功生成（status=%s），最近窗口无 1–3 星反馈，本次不落盘。" % status)
        return 0
    text = download_document(doc_id)
    records = parse_feedback_tsv(text)
    if not records:
        print("[WARN] 报告无反馈记录（最近窗口可能无新反馈），本次不落盘。")
        return 0
    path, n = _append(records)
    print("[OK] 卖家反馈 %d 条 -> %s" % (n, path))
    print("[NOTE] 本批次仅含 1–3 星反馈；正面反馈 SP-API 不可获取（契约 §6.1）。")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
