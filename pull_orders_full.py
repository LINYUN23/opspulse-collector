#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""补拉 9 月全量订单：CreatedAfter 全量拉取（全状态）+ 每个订单明细，落盘后由 sync_rds 同步"""
import json, os, sys, time, urllib.parse, sqlite3
sys.path.insert(0, "/opt/opspulse/collector")
import auth
from collectors import _append, _tok

MARKETPLACE_US = "ATVPDKIKX0DER"
CREATED_AFTER = "2026-08-25T00:00:00Z"   # 覆盖 9 月全月 + 缓冲

def pull_orders_full():
    orders, next_token = [], None
    while True:
        if next_token:
            p = "/orders/v0/orders?NextToken=%s" % _tok(next_token)
        else:
            p = "/orders/v0/orders?MarketplaceIds=%s&MaxResultsPerPage=100&CreatedAfter=%s&OrderStatuses=Unshipped,PartiallyShipped,Shipped,Canceled,Unfulfillable,PendingAvailability,Pending" % (
                MARKETPLACE_US, urllib.parse.quote(CREATED_AFTER, safe=""))
        st, body = auth.sp_get(p)
        if st != 200:
            raise RuntimeError("HTTP %s: %s" % (st, body[:400]))
        data = json.loads(body)
        payload = data.get("payload") or {}
        recs = payload.get("Orders") or []
        orders.extend(recs)
        next_token = payload.get("NextToken")
        print("  page: +%d (total %d)" % (len(recs), len(orders)), flush=True)
        if not next_token:
            break
    return orders

def pull_items(order_id):
    items, next_token = [], None
    while True:
        if next_token:
            p = "/orders/v0/orders/%s/orderItems?NextToken=%s" % (order_id, _tok(next_token))
        else:
            p = "/orders/v0/orders/%s/orderItems?MarketplaceIds=%s" % (order_id, MARKETPLACE_US)
        st, body = auth.sp_get(p)
        if st != 200:
            print("  items HTTP %s for %s: %s" % (st, order_id, body[:200]), flush=True)
            return []
        data = json.loads(body)
        payload = data.get("payload") or {}
        recs = payload.get("OrderItems") or []
        items.extend(recs)
        next_token = payload.get("NextToken")
        if not next_token:
            break
    return items

if __name__ == "__main__":
    print("step1 全量拉订单 (CreatedAfter=%s)..." % CREATED_AFTER, flush=True)
    orders = pull_orders_full()
    print("共拉取订单 %d 条" % len(orders), flush=True)
    for o in orders:
        o["_marketplace"] = MARKETPLACE_US
    p1, n1 = _append("orders", orders)
    print("orders 落盘: %s (%d 行)" % (p1, n1), flush=True)

    print("step2 拉每个订单明细...", flush=True)
    all_items = []
    for i, o in enumerate(orders):
        oid = o.get("AmazonOrderId")
        if not oid:
            continue
        items = pull_items(oid)
        for it in items:
            it["_order"] = {"AmazonOrderId": oid, "PurchaseDate": o.get("PurchaseDate")}
        all_items.extend(items)
        if (i + 1) % 25 == 0:
            print("  订单 %d/%d, 明细累计 %d" % (i + 1, len(orders), len(all_items)), flush=True)
        time.sleep(0.15)
    p2, n2 = _append("order_items", all_items)
    print("order_items 落盘: %s (%d 行)" % (p2, n2), flush=True)
    print("DONE", flush=True)
