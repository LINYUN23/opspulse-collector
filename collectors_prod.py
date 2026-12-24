#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 采集器 - 首批接口客户端 + 本地落盘 + 游标断点
只读操作，全部经 auth.sp_* 签名调用（仅从香港 ECS 公网 IP 发起）
存储：/opt/opspulse/data/<api>/<YYYYMMDD>/<ts>.jsonl；游标：state.db(SQLite)
"""
import json
import os
import sqlite3
import time
import urllib.parse
import urllib.request

import auth

MARKETPLACE_US = "ATVPDKIKX0DER"

DATA_ROOT = "/opt/opspulse/data"
STATE_DB = "/opt/opspulse/collector/state.db"


def _tok(next_token):
    return urllib.parse.quote(next_token, safe="")


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(api, records):
    """原始记录落盘（JSONL，按天分文件）"""
    d = os.path.join(DATA_ROOT, api, _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def get_cursor(api):
    with sqlite3.connect(STATE_DB) as c:
        row = c.execute("SELECT last_value FROM cursors WHERE api=?", (api,)).fetchone()
        return row[0] if row else None


def set_cursor(api, value):
    with sqlite3.connect(STATE_DB) as c:
        c.execute(
            "INSERT INTO cursors(api, last_value, updated_at) VALUES(?,?,?) "
            "ON CONFLICT(api) DO UPDATE SET last_value=excluded.last_value, updated_at=excluded.updated_at",
            (api, value, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
        )


def _init_db():
    with sqlite3.connect(STATE_DB) as c:
        c.execute("CREATE TABLE IF NOT EXISTS cursors (api TEXT PRIMARY KEY, last_value TEXT, updated_at TEXT)")


def _page_all(path, env="na", headers=None):
    """带 NextToken 分页的完整拉取，返回记录列表（自动跟随分页）"""
    records, next_token = [], None
    while True:
        p = path + ("&NextToken=" + next_token if next_token else "")
        st, body = auth.sp_get(p, env=env, headers=headers)
        if st != 200:
            raise RuntimeError("HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        key = "payload" if "payload" in data else ("nextToken" if "nextToken" in data else None)
        records.extend(data.get("payload") or (data if isinstance(data, list) else []))
        next_token = data.get("nextToken")
        if not next_token:
            break
    return records


def pull_orders(since):
    """订单增量：CreatedAfter 游标，含分页；返回 (记录数, 新游标)"""
    path = ("/orders/v0/orders?MarketplaceIds=%s&MaxResultsPerPage=100"
            "&OrderStatuses=Unshipped,PartiallyShipped,Shipped,PendingAvailability&CreatedAfter=%s"
            % (MARKETPLACE_US, since))
    st, body = auth.sp_get(path)
    if st != 200:
        raise RuntimeError("Orders HTTP %s: %s" % (st, body[:300]))
    data = json.loads(body)
    orders = data.get("payload", {}).get("Orders", [])
    next_token = data.get("payload", {}).get("NextToken")
    while next_token:
        # Orders API：带 NextToken 时不得携带其他参数，且须 URL 编码
        st, body = auth.sp_get("/orders/v0/orders?NextToken=%s" % _tok(next_token))
        if st != 200:
            raise RuntimeError("Orders page HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        orders.extend(data.get("payload", {}).get("Orders", []))
        next_token = data.get("payload", {}).get("NextToken")
    return orders


def pull_inventory():
    """FBA 库存汇总（v1 要求 granularityType/granularityId，含分页）"""
    path = ("/fba/inventory/v1/summaries?granularityType=Marketplace&granularityId=%s"
            "&marketplaceIds=%s&details=false&pageSize=50" % (MARKETPLACE_US, MARKETPLACE_US))
    records, next_token = [], None
    while True:
        p = path + ("&NextToken=" + next_token if next_token else "")
        st, body = auth.sp_get(p)
        if st != 200:
            raise RuntimeError("Inventory HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        payload = data.get("payload", {}) or {}
        records.extend(payload.get("inventorySummaries", []) or [])
        next_token = payload.get("nextToken")
        if not next_token:
            break
    return records


def pull_finances(since):
    """财务事件增量：PostedAfter 游标"""
    path = "/finances/v0/financialEvents?PostedAfter=%s&MaxResultsPerPage=100" % since
    events, next_token = [], None
    while True:
        # Finances API：带 NextToken 时不得携带其他参数，且须 URL 编码
        p = "/finances/v0/financialEvents?NextToken=%s" % _tok(next_token) if next_token else path
        st, body = auth.sp_get(p)
        if st != 200:
            raise RuntimeError("Finances HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        fe = data.get("payload", {}).get("FinancialEvents", {})
        events.extend(fe.get("ShipmentEventList", []) or [])
        events.extend(fe.get("RefundEventList", []) or [])
        events.extend(fe.get("DebitEventList", []) or [])
        events.extend(fe.get("LoanServicingEventList", []) or [])
        events.extend(fe.get("AdjustmentEventList", []) or [])
        next_token = data.get("payload", {}).get("NextToken")
        if not next_token:
            break
    return events


def pull_order_items(orders):
    """订单明细：对本次增量订单逐单拉 OrderItems（限速 0.5rps，每单 2s）
    每行记录 = 一个订单项，附加 amazon_order_id / order_purchase_date 便于关联"""
    oid_date = {o.get("AmazonOrderId"): o.get("PurchaseDate") for o in orders if o.get("AmazonOrderId")}
    items = []
    for oid in oid_date:
        for attempt in (1, 2):
            st, body = auth.sp_get("/orders/v0/orders/%s/orderItems?MarketplaceIds=%s" % (oid, MARKETPLACE_US))
            if st == 200:
                data = json.loads(body)
                for it in data.get("payload", {}).get("OrderItems", []) or []:
                    rec = dict(it)
                    rec["amazon_order_id"] = oid
                    rec["order_purchase_date"] = oid_date.get(oid)
                    items.append(rec)
                break
            if st in (429, 403, 500, 503):
                time.sleep(5 * attempt)
                continue
            # 其它错误（如订单明细暂不可见）跳过该单
            break
        time.sleep(2)
    return items


def pull_sales_traffic(day):
    """Sales&Traffic 日报（Reports API 异步：创建→轮询→下载）"""
    from datetime import datetime, timedelta, timezone
    end = datetime.fromisoformat(day + "T00:00:00Z")
    start = end - timedelta(days=1)
    start_s, end_s = start.isoformat().replace("+00:00", "Z"), end.isoformat().replace("+00:00", "Z")
    report = {
        "reportType": "GET_SALES_AND_TRAFFIC_REPORT",
        "dataStartTime": start_s,
        "dataEndTime": end_s,
        "marketplaceIds": [MARKETPLACE_US],
    }
    st, body = auth.sp_post("/reports/2021-06-30/reports", payload=report)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, body[:300]))
    rid = json.loads(body).get("reportId")
    url = None
    for _ in range(30):
        time.sleep(10)
        st, body = auth.sp_get("/reports/2021-06-30/reports/%s" % rid)
        if st != 200:
            continue
        r = json.loads(body)
        if r.get("processingStatus") == "DONE":
            url = r.get("reportDocumentId")
            break
        if r.get("processingStatus") in ("CANCELLED", "FATAL"):
            raise RuntimeError("Report %s" % r.get("processingStatus"))
    if not url:
        raise RuntimeError("报告超时")
    st, body = auth.sp_get("/reports/2021-06-30/documents/%s" % url)
    if st != 200:
        raise RuntimeError("文档 HTTP %s" % st)
    doc = json.loads(body)
    req = urllib.request.Request(doc["url"])
    with urllib.request.urlopen(req, timeout=60) as resp:
        raw = resp.read()
    import gzip
    if doc.get("compressionAlgorithm") == "GZIP":
        raw = gzip.decompress(raw)
    return json.loads(raw.decode("utf-8"))


def pull_listings():
    """商品目录+实时价格（Reports API：GET_MERCHANT_LISTINGS_ALL_DATA）
    返回 [{sku, asin, title, price, quantity, image_url, open_date, item_note, item_condition, fetched_at}]
    """
    from datetime import datetime, timezone
    report = {
        "reportType": "GET_MERCHANT_LISTINGS_ALL_DATA",
        "marketplaceIds": [MARKETPLACE_US],
    }
    st, body = auth.sp_post("/reports/2021-06-30/reports", payload=report)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, body[:300]))
    rid = json.loads(body).get("reportId")
    url = None
    for _ in range(30):
        time.sleep(10)
        st, body = auth.sp_get("/reports/2021-06-30/reports/%s" % rid)
        if st != 200:
            continue
        r = json.loads(body)
        if r.get("processingStatus") == "DONE":
            url = r.get("reportDocumentId")
            break
        if r.get("processingStatus") in ("CANCELLED", "FATAL"):
            raise RuntimeError("Report %s" % r.get("processingStatus"))
    if not url:
        raise RuntimeError("报告超时")
    st, body = auth.sp_get("/reports/2021-06-30/documents/%s" % url)
    if st != 200:
        raise RuntimeError("文档 HTTP %s" % st)
    doc = json.loads(body)
    req = urllib.request.Request(doc["url"])
    with urllib.request.urlopen(req, timeout=60) as resp:
        raw = resp.read()
    import gzip
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    text = raw.decode("utf-8", "replace").replace("\ufeff", "")
    lines = [l for l in text.splitlines() if l.strip()]
    if not lines:
        return []
    hdr = [h.strip() for h in lines[0].split("\t")]
    idx = {name: i for i, name in enumerate(hdr)}

    def col(name):
        i = idx.get(name)
        if i is None or i >= len(cells):
            return ""
        return cells[i].strip()

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out = []
    for ln in lines[1:]:
        cells = ln.split("\t")
        if len(cells) < len(hdr):
            cells += [""] * (len(hdr) - len(cells))
        rec = {
            "sku": col("seller-sku"),
            "asin": col("product-id"),
            "title": col("item-name"),
            "price": col("price"),
            "quantity": col("quantity"),
            "image_url": col("image-url"),
            "open_date": col("open-date"),
            "item_note": col("item-note"),
            "item_condition": col("item-condition"),
            "fetched_at": now,
        }
        if rec["sku"] or rec["asin"]:
            out.append(rec)
    return out


def run_pull(scope="full"):
    _init_db()
    report = {}
    # 1) 订单增量
    since = get_cursor("orders") or "2026-10-01T00:00:00Z"
    orders = pull_orders(since)
    p, n = _append("orders", orders)
    new_since = max([o.get("PurchaseDate", since) for o in orders] + [since])
    set_cursor("orders", new_since)
    report["orders"] = "%d 条 -> %s" % (n, p)
    # 1b) 订单明细（SKU/ASIN/单价）——跟随订单增量
    if orders:
        oi = pull_order_items(orders)
        p2, n2 = _append("order_items", oi)
        report["order_items"] = "%d 条 -> %s" % (n2, p2)
    else:
        report["order_items"] = "0 条（无新订单）"
    if scope == "orders":
        return report
    # 2) FBA 库存
    inv = pull_inventory()
    p, n = _append("inventory", inv)
    report["inventory"] = "%d 条 -> %s" % (n, p)
    # 3) 财务事件
    since = get_cursor("finances") or "2026-10-01T00:00:00Z"
    ev = pull_finances(since)
    p, n = _append("finances", ev)
    new_since = max([e.get("PostedDate", since) for e in ev] + [since])
    set_cursor("finances", new_since)
    report["finances"] = "%d 条 -> %s" % (n, p)
    # 4) Sales & Traffic 日报（Reports API 异步，拉昨天 UTC；失败不中断其它接口）
    try:
        from datetime import datetime, timedelta, timezone
        yday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
        st_report = pull_sales_traffic(yday)
        p, n = _append("sales", [st_report])
        report["sales"] = "%d 份 -> %s" % (n, p)
    except Exception as e:
        report["sales"] = "FAIL: %s" % e
    # 5) 商品目录+实时价格（Reports API；失败不中断其它接口）
    try:
        listings = pull_listings()
        p, n = _append("catalog", listings)
        report["catalog"] = "%d 条 -> %s" % (n, p)
    except Exception as e:
        report["catalog"] = "FAIL: %s" % e
    return report


if __name__ == "__main__":
    import sys
    scope = sys.argv[1] if len(sys.argv) > 1 else "full"
    for r, v in run_pull(scope).items():
        print("%-12s %s" % (r, v))
