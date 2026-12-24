#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 订单指标采集器（Sales API v1 getOrderMetrics）
- 按天回拉近 N 天：订单数/件数/销售额/均价（可含 B2B 细分）
- 落盘 /opt/opspulse/data/sales_api/<YYYYMMDD>/<ts>.jsonl
"""
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
import auth

MARKETPLACE = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
DAYS_BACK = 15  # 每天跑一次，回扫 15 天覆盖缺口


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "sales_api", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def run():
    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=DAYS_BACK)
    interval = "%s--%s" % (start.strftime("%Y-%m-%dT%H:%M:%SZ"), end.strftime("%Y-%m-%dT%H:%M:%SZ"))
    records = []
    # 全体 + B2B 两次（buyerType 过滤，便于 App 展示 B2B 占比）
    for buyer in ("All", "B2B"):
        path = ("/sales/v1/orderMetrics?marketplaceIds=%s&interval=%s&granularity=Day&buyerType=%s"
                % (MARKETPLACE, interval, buyer))
        st, body = auth.sp_get(path)
        if st != 200:
            print("[WARN] orderMetrics(%s) HTTP %s: %s" % (buyer, st, body[:200]))
            continue
        payload = (json.loads(body)).get("payload") or []
        for m in payload:
            records.append({
                "interval": m.get("interval"),
                "buyer_type": buyer,
                "unit_count": m.get("unitCount"),
                "order_item_count": m.get("orderItemCount"),
                "order_count": m.get("orderCount"),
                "average_unit_price": (m.get("averageUnitPrice") or {}).get("amount"),
                "total_sales": (m.get("totalSales") or {}).get("amount"),
                "currency": (m.get("totalSales") or {}).get("currencyCode"),
            })
        time.sleep(0.3)
    if records:
        path, n = _append(records)
        print("[OK] %d 条 -> %s" % (n, path))
        return {"sales_api": "%d 条 -> %s" % (n, path)}
    print("[INFO] 无记录")
    return {"sales_api": "0 条"}


if __name__ == "__main__":
    try:
        for k, v in run().items():
            print("%-12s %s" % (k, v))
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(0)
