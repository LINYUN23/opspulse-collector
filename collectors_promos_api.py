#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 官方促销采集器（Promotions API 2025-12-01 searchPromotions）
- 拉取全部促销（DEAL / PRICE_DISCOUNT / COUPON），含状态/排期/费用快照
- 落盘 /opt/opspulse/data/promos_api/<YYYYMMDD>/<ts>.jsonl
- getSelection 需更高权限（403），促销-商品映射由 sync 端用 promotionTitle 匹配 catalog
"""
import json
import os
import sys
import time
import urllib.parse
import auth

MARKETPLACE = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "promos_api", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def run():
    path = "/promotions/2025-12-01/promotions?marketplaceIds=%s" % MARKETPLACE
    st, body = auth.sp_get(path)
    if st != 200:
        print("[FAIL] searchPromotions HTTP %s: %s" % (st, body[:300]))
        sys.exit(0)
    data = json.loads(body)
    promos = data.get("promotions") or []
    records = []
    for p in promos:
        sch = p.get("schedule") or {}
        sel = p.get("selection") or {}
        fee = ((p.get("feeSnapshot") or {}).get("previewedFeeRates") or {})
        up = fee.get("upfrontFee") or {}
        var = fee.get("variableFee") or {}
        records.append({
            "promotion_id": p.get("promotionId"),
            "tracking_id": p.get("trackingId"),
            "marketplace_id": p.get("marketplaceId"),
            "promotion_title": p.get("promotionTitle"),
            "promotion_type": p.get("promotionType"),
            "status": p.get("status"),
            "created_date": p.get("createdDate"),
            "last_updated_date": p.get("lastUpdatedDate"),
            "schedule_start": sch.get("startDate"),
            "schedule_end": sch.get("endDate"),
            "event_id": sch.get("eventId"),
            "selection_id": sel.get("selectionId"),
            "selection_type": sel.get("type"),
            "upfront_fee": (up.get("rate") or {}).get("amount"),
            "upfront_fee_frequency": up.get("frequency"),
            "variable_fee_pct": var.get("salesPercentage"),
            "fee_cap_amount": (var.get("feeCapAmount") or {}).get("amount"),
        })
    if not records:
        print("[INFO] 无促销记录")
        return {"promos_api": "0 条"}
    path, n = _append(records)
    print("[OK] %d 条 -> %s" % (n, path))
    return {"promos_api": "%d 条 -> %s" % (n, path)}


if __name__ == "__main__":
    try:
        for k, v in run().items():
            print("%-12s %s" % (k, v))
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(0)
