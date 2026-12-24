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
import store_creds

MARKETPLACE_US = "ATVPDKIKX0DER"

DATA_ROOT = "/opt/opspulse/data"
STATE_DB = "/opt/opspulse/collector/state.db"

# 多店铺上下文：main 外壳逐店切换；_append 与游标据此隔离
_CURRENT_STORE = 1


def _tok(next_token):
    return urllib.parse.quote(next_token, safe="")


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(api, records):
    """原始记录落盘（JSONL，按天分文件）；注入当前店铺 _store_id"""
    d = os.path.join(DATA_ROOT, api, _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            if isinstance(r, dict):
                r["_store_id"] = _CURRENT_STORE
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def get_cursor(api):
    key = "%s:%s" % (_CURRENT_STORE, api)
    with sqlite3.connect(STATE_DB) as c:
        row = c.execute("SELECT last_value FROM cursors WHERE api=?", (key,)).fetchone()
        if row:
            return row[0]
        # 兼容旧全局游标（多店改造前的数据均属店铺 1）
        if _CURRENT_STORE == 1:
            old = c.execute("SELECT last_value FROM cursors WHERE api=?", (api,)).fetchone()
            if old:
                return old[0]
        return None


def set_cursor(api, value):
    key = "%s:%s" % (_CURRENT_STORE, api)
    with sqlite3.connect(STATE_DB) as c:
        c.execute(
            "INSERT INTO cursors(api, last_value, updated_at) VALUES(?,?,?) "
            "ON CONFLICT(api) DO UPDATE SET last_value=excluded.last_value, updated_at=excluded.updated_at",
            (key, value, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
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
    """订单增量：LastUpdatedAfter 游标、全状态（含 Pending/Canceled），含分页"""
    path = ("/orders/v0/orders?MarketplaceIds=%s&MaxResultsPerPage=100&LastUpdatedAfter=%s"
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
            "&marketplaceIds=%s&details=true&pageSize=50" % (MARKETPLACE_US, MARKETPLACE_US))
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
        events.extend(fe.get("ServiceFeeEventList", []) or [])
        next_token = data.get("payload", {}).get("NextToken")
        if not next_token:
            break
    return events


def pull_transactions(since):
    """交易明细增量（Finances API v2024-06-19 listTransactions，与后台"交易明细"页面同源）
    postedAfter 游标，跟随 nextToken 分页；限流 0.5rps（每页间隔 2s），burst 10
    返回完整 transaction 记录（含 transactionStatus/accountType/items.breakdowns）"""
    path = "/finances/2024-06-19/transactions?postedAfter=%s&maxResults=200" % since
    records, next_token = [], None
    while True:
        p = path + ("&nextToken=%s" % _tok(next_token) if next_token else "")
        st, body = auth.sp_get(p)
        if st != 200:
            raise RuntimeError("Transactions HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        payload = data.get("payload") or {}
        page = payload.get("transactions") or []
        records.extend(page)
        next_token = payload.get("nextToken")
        if not next_token:
            break
        time.sleep(2)  # 限流 0.5 rps
    return records


def pull_balances():
    """账户余额快照（Finances API v2024-06-19 listBalances，无需参数返回全部收款账户）
    美国站 STANDARD_ORDERS 含 TOTAL(账户余额)/AVAILABLE(可立即转账)/RESERVED→DEFERRED(延迟转账)"""
    st, body = auth.sp_get("/finances/2024-06-19/balances")
    if st != 200:
        raise RuntimeError("Balances HTTP %s: %s" % (st, body[:300]))
    data = json.loads(body)
    return (data.get("payload") or {}).get("balances") or []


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
            "image_url": col("item-image-url"),
            "is_parent": (col("item-is-parent").strip().upper() == "YES") or (col("seller-sku").strip().endswith("-Parent")),
            "open_date": col("open-date"),
            "item_note": col("item-note"),
            "item_condition": col("item-condition"),
            "fetched_at": now,
        }
        if rec["sku"] or rec["asin"]:
            out.append(rec)
    return out


def pull_pricing():
    """当前成交价（SP-API Pricing v0 getPricing）：按 ASIN 拉 ListPrice / BuyBoxPrice
    BuyBoxPrice 即买家实际成交价（含限时促销/折扣）；有促销时 BuyBoxPrice < ListPrice。
    返回 [{asin, sku, list_price, buybox_price, price, fetched_at}]；失败抛异常。
    """
    # ASIN→SKU 映射 + 在售 ASIN 列表，取自最近一次 catalog 落盘（排除父体）
    asin2sku = {}
    base = os.path.join(DATA_ROOT, "catalog")
    if os.path.isdir(base):
        days = sorted(os.listdir(base))
        for d in reversed(days):
            ddir = os.path.join(base, d)
            if not os.path.isdir(ddir):
                continue
            files = sorted(os.listdir(ddir))
            for fname in reversed(files):
                with open(os.path.join(ddir, fname), encoding="utf-8") as f:
                    for ln in f:
                        ln = ln.strip()
                        if not ln:
                            continue
                        try:
                            r = json.loads(ln)
                        except Exception:
                            continue
                        sku = r.get("sku") or ""
                        a = r.get("asin") or ""
                        if a and not (r.get("is_parent") or sku.endswith("-Parent")):
                            asin2sku.setdefault(a, sku)
                if asin2sku:
                    break
            if asin2sku:
                break
    asins = list(asin2sku)
    if not asins:
        return []
    records = []
    for i in range(0, len(asins), 20):
        chunk = ",".join(asins[i:i + 20])
        path = "/products/pricing/v0/price?Asins=%s&ItemType=Asin&MarketplaceId=%s" % (
            urllib.parse.quote(chunk, safe=","), MARKETPLACE_US)
        st, body = auth.sp_get(path)
        if st != 200:
            raise RuntimeError("Pricing HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        for item in data.get("payload", []) or []:
            if item.get("status") != "Success":
                continue
            asin = item.get("ASIN", "")
            prod = item.get("Product", {}) or {}
            offers = prod.get("Offers") or []
            if not isinstance(offers, list):
                offers = []
            buybox_price = None
            listing_price = None
            business_price = None
            for o in offers:
                if not isinstance(o, dict):
                    continue
                bp = ((o.get("BuyingPrice") or {}).get("ListingPrice") or {}).get("Amount")
                if bp is not None and buybox_price is None:
                    try:
                        buybox_price = float(bp)
                    except (TypeError, ValueError):
                        pass
                rp = (o.get("RegularPrice") or {}).get("Amount")
                if rp is not None and listing_price is None:
                    try:
                        listing_price = float(rp)
                    except (TypeError, ValueError):
                        pass
                # 企业价（B2B）：Offer 的 BusinessPrice；企业单 Pending 金额兜底用
                if business_price is None:
                    bp2 = (o.get("BusinessPrice") or {}).get("Amount")
                    if bp2 is not None:
                        try:
                            business_price = float(bp2)
                        except (TypeError, ValueError):
                            pass
            if asin and (listing_price is not None or buybox_price is not None):
                now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                records.append({
                    "asin": asin,
                    "sku": asin2sku.get(asin, ""),
                    "list_price": listing_price,
                    "buybox_price": buybox_price,
                    "business_price": business_price,
                    "price": buybox_price if buybox_price is not None else listing_price,
                    "fetched_at": now,
                })
    return records


def run_pull_store(scope="full"):
    global _CURRENT_STORE
    _init_db()
    report = {}
    # 1) 订单增量
    since = get_cursor("orders") or "2026-10-01T00:00:00Z"
    orders = pull_orders(since)
    p, n = _append("orders", orders)
    new_since = max([o.get("LastUpdateDate", since) for o in orders] + [since])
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
        # 当前成交价（BuyBox，含促销）随订单增量每 30 分钟刷新；失败不中断订单同步
        try:
            pr = pull_pricing()
            p, n = _append("pricing", pr)
            report["pricing"] = "%d 条 -> %s" % (n, p)
        except Exception as e:
            report["pricing"] = "FAIL: %s" % e
        # 账户余额快照随订单增量每 30 分钟刷新（listBalances 开销小）
        try:
            bals = pull_balances()
            p, n = _append("balances", bals)
            report["balances"] = "%d 条 -> %s" % (n, p)
        except Exception as e:
            report["balances"] = "FAIL: %s" % e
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
    # 3b) 交易明细（后台"交易明细"页面同源；增量游标，重叠窗口 5 分钟靠 transaction_id 幂等去重）
    try:
        from datetime import datetime, timedelta, timezone
        txn_since = get_cursor("transactions") or "2026-08-01T00:00:00Z"
        txs = pull_transactions(txn_since)
        p, n = _append("transactions", txs)
        new_since = max([t.get("postedDate", txn_since) for t in txs] + [txn_since])
        # 游标回退 5 分钟，避免同一秒内多条交易被漏拉（重叠由 transaction_id 去重兜底）
        new_dt = datetime.fromisoformat(new_since.replace("Z", "+00:00")) - timedelta(minutes=5)
        set_cursor("transactions", new_dt.strftime("%Y-%m-%dT%H:%M:%SZ"))
        report["transactions"] = "%d 条 -> %s" % (n, p)
    except Exception as e:
        report["transactions"] = "FAIL: %s" % e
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
    # 6) 账户余额快照（listBalances 全账户；失败不中断其它接口）
    try:
        bals = pull_balances()
        p, n = _append("balances", bals)
        report["balances"] = "%d 条 -> %s" % (n, p)
    except Exception as e:
        report["balances"] = "FAIL: %s" % e
    return report


def run_pull(scope="full"):
    """多店外壳：逐店设置上下文后执行单店采集；单店失败不影响其他店"""
    global _CURRENT_STORE
    stores = store_creds.list_active_stores("spapi")
    print("[INFO] active 店铺 %d 家：%s" % (len(stores), stores), flush=True)
    if not stores:
        return {}
    ok, fail = 0, 0
    for store_id in stores:
        _CURRENT_STORE = store_id
        try:
            auth.set_store_context(store_id)
            print("[INFO] === 店铺 %s 开始（scope=%s）===" % (store_id, scope), flush=True)
            for r, v in run_pull_store(scope).items():
                print("%-12s %s" % (r, v))
            ok += 1
        except Exception as e:
            fail += 1
            print("[WARN] 店铺 %s 采集失败：%s" % (store_id, e), flush=True)
            import traceback
            traceback.print_exc()
        finally:
            try:
                auth.clear_store_context()
            except Exception:
                pass
    print("[DONE] 采集结束：成功 %d，失败 %d" % (ok, fail), flush=True)
    return {}


if __name__ == "__main__":
    import sys
    scope = sys.argv[1] if len(sys.argv) > 1 else "full"
    run_pull(scope)
