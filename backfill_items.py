#!/usr/bin/env python3
"""一次性回填：对 orders 目录已有全部订单拉取 OrderItems 明细（SKU/ASIN/单价）"""
import json
import os
import sys
import time
import glob

sys.path.insert(0, "/opt/opspulse/collector")
import auth
import collectors

oids = set()
for f in glob.glob("/opt/opspulse/data/orders/*/*.jsonl"):
    with open(f, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            oid = o.get("AmazonOrderId")
            if oid:
                oids.add(oid)

print("unique orders:", len(oids))
# 订单 -> 下单时间 映射（写入明细，避免 purchase_date 为 NULL）
order_time = {}
for f in glob.glob("/opt/opspulse/data/orders/*/*.jsonl"):
    with open(f, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            oid = o.get("AmazonOrderId")
            if oid:
                order_time.setdefault(oid, o.get("PurchaseDate"))


items = []
failed = []
for oid in sorted(oids):
    ok = False
    for attempt in (1, 2):
        st, body = auth.sp_get("/orders/v0/orders/%s/orderItems?MarketplaceIds=%s" % (oid, collectors.MARKETPLACE_US))
        if st == 200:
            data = json.loads(body)
            for it in data.get("payload", {}).get("OrderItems", []) or []:
                rec = dict(it)
                rec["amazon_order_id"] = oid
                rec["order_purchase_date"] = order_time.get(oid)
                items.append(rec)
            ok = True
            break
        if st in (429, 403, 500, 503):
            time.sleep(5 * attempt)
            continue
        break
    if not ok:
        failed.append(oid)
    time.sleep(2)

p, n = collectors._append("order_items", items)
print("items appended:", n, "->", p)
print("failed orders:", len(failed), failed[:10])
