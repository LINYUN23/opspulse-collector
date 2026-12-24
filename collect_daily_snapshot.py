#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
每日 Offer 快照采集器（US 先行，JP 预留）
================================================================================
把「listing 状态 / 页面售价 / Deal / Coupon / Points / 佣金 / FBA」按 ASIN 汇总成
当天快照，落盘 JSONL，再由 sync_daily_snapshot.py 写入 RDS。全部数据不依赖出单。

数据来源：
  1) Reports API  GET_MERCHANT_LISTINGS_ALL_DATA —— status(Active/Inactive)、seller-sku、asin1
  2) Pricing API  /products/pricing/v0/price      —— RegularPrice(原价)、ListingPrice(成交/Deal价)、Points
  3) Promotions   searchPromotions + getSelection —— benefit 折扣 + 促销到 ASIN 映射
  4) Fees API     /products/fees/v0/items/{asin}/feesEstimate —— 按净价 base 估佣金/FBA

状态：A=Deal+Coupon，B=Deal 无 Coupon，C=无 Deal 无 Coupon
落盘：/opt/opspulse/data/daily_snapshot/<YYYYMMDD>/<ts>.jsonl
================================================================================
"""
import argparse
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import auth

DATA_ROOT = "/opt/opspulse/data"
SNAP_API = "daily_snapshot"

MARKETPLACES = {
    "US": {"id": "ATVPDKIKX0DER", "currency": "USD", "points": False, "tz": "America/Los_Angeles"},
    "JP": {"id": "A1VC38T7YXB528", "currency": "JPY", "points": True, "tz": "Asia/Tokyo"},
}


def _now():
    return datetime.now(timezone.utc)


def _today_compact():
    return _now().strftime("%Y%m%d")


def _today_iso_day():
    return _now().strftime("%Y-%m-%d")


# 站点本地日历日（与流量表口径一致，非 UTC）
def _local_day(tzname):
    from zoneinfo import ZoneInfo
    return _now().astimezone(ZoneInfo(tzname)).strftime("%Y-%m-%d")


def _f(v):
    try:
        if v in (None, "", "None"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _r2(v):
    return round(float(v or 0) + 1e-9, 2)


def _append(records, mk):
    d = os.path.join(DATA_ROOT, SNAP_API, mk, _today_compact())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


# ------------------------------------------------------------------------------
# 1) Merchant Listings 报告：status / sku / asin
# ------------------------------------------------------------------------------
def _wait_report(report_type, marketplace_id):
    rep = {"reportType": report_type, "marketplaceIds": [marketplace_id]}
    st, body = auth.sp_post("/reports/2021-06-30/reports", payload=rep)
    if st != 202:
        raise RuntimeError("CreateReport HTTP %s: %s" % (st, body[:200]))
    rid = json.loads(body).get("reportId")
    doc_id = None
    for _ in range(30):
        time.sleep(10)
        st, body = auth.sp_get("/reports/2021-06-30/reports/%s" % rid)
        if st != 200:
            continue
        j = json.loads(body)
        if j.get("processingStatus") == "DONE":
            doc_id = j.get("reportDocumentId")
            break
        if j.get("processingStatus") in ("CANCELLED", "FATAL"):
            raise RuntimeError("报告 %s" % j.get("processingStatus"))
    if not doc_id:
        raise RuntimeError("报告超时")
    st, body = auth.sp_get("/reports/2021-06-30/documents/%s" % doc_id)
    doc = json.loads(body)
    raw = urllib.request.urlopen(urllib.request.Request(doc["url"]), timeout=60).read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return raw.decode("utf-8", "replace").replace("\ufeff", "")


def pull_listing_map(marketplace_id):
    text = _wait_report("GET_MERCHANT_LISTINGS_ALL_DATA", marketplace_id)
    lines = [l for l in text.splitlines() if l.strip()]
    hdr = [h.strip() for h in lines[0].split("\t")]
    idx = {name: i for i, name in enumerate(hdr)}

    def col(cells, name):
        i = idx.get(name)
        if i is None or i >= len(cells):
            return ""
        return cells[i].strip()

    out = {}
    for ln in lines[1:]:
        cells = ln.split("\t")
        if len(cells) < len(hdr):
            cells += [""] * (len(hdr) - len(cells))
        asin = col(cells, "asin1") or col(cells, "product-id")
        sku = col(cells, "seller-sku")
        if not asin:
            continue
        out[asin] = {
            "sku": sku,
            "listing_status": col(cells, "status") or None,
            "report_price": _f(col(cells, "price")),
            "quantity": _f(col(cells, "quantity")),
            "fulfillment_channel": col(cells, "fulfillment-channel"),
        }
    return out


# ------------------------------------------------------------------------------
# 2) Pricing：原价 / 成交(Deal)价 / Points
# ------------------------------------------------------------------------------
def pull_pricing_map(asins, marketplace_id, with_points):
    out = {}
    for i in range(0, len(asins), 20):
        chunk = ",".join(asins[i:i + 20])
        path = ("/products/pricing/v0/price?Asins=%s&ItemType=Asin&MarketplaceId=%s"
                % (urllib.parse.quote(chunk, safe=","), marketplace_id))
        st, body = auth.sp_get(path)
        if st != 200:
            print("[WARN] pricing HTTP %s: %s" % (st, body[:160]))
            continue
        for item in json.loads(body).get("payload", []) or []:
            if item.get("status") != "Success":
                continue
            asin = item.get("ASIN")
            regular = buybox = points_fee = None
            for o in (item.get("Product", {}) or {}).get("Offers", []) or []:
                if not isinstance(o, dict):
                    continue
                if buybox is None:
                    buybox = _f(((o.get("BuyingPrice") or {}).get("ListingPrice") or {}).get("Amount"))
                if regular is None:
                    regular = _f((o.get("RegularPrice") or {}).get("Amount"))
                if with_points and points_fee is None:
                    pts = o.get("Points") or {}
                    pn = pts.get("PointsNumber")
                    if pn is not None:
                        points_fee = float(pn)  # 1 point = 1 JPY
            out[asin] = {"regular": regular, "buybox": buybox, "points_fee": points_fee}
        time.sleep(0.3)
    return out


# ------------------------------------------------------------------------------
# 3) Promotions：生效判断 + benefit + getSelection 映射
# ------------------------------------------------------------------------------
def _parse_iso(s):
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None


def _is_live(promo, now):
    if (promo.get("status") or "").upper() in ("CANCELLED", "EXPIRED"):
        return False
    sch = promo.get("schedule") or {}
    start = _parse_iso(sch.get("startDate"))
    end = _parse_iso(sch.get("endDate"))
    if start and now < start:
        return False
    if end and now > end:
        return False
    return True


def _get_selection_asins(promo, marketplace_id):
    sel = promo.get("selection") or {}
    sid = sel.get("selectionId")
    rev = sel.get("revisionId")
    pid = promo.get("promotionId")
    if not sid or rev is None or not pid:
        return []
    asins, token = [], None
    while True:
        path = ("/promotions/2025-12-01/promotions/%s/selections/%s?marketplaceId=%s&revisionId=%s&limit=50"
                % (pid, sid, marketplace_id, rev))
        if token:
            path += "&paginationToken=%s" % urllib.parse.quote(token, safe="")
        st, body = auth.sp_get(path)
        if st != 200:
            print("[WARN] getSelection HTTP %s: %s" % (st, body[:160]))
            break
        selection = (json.loads(body).get("selection") or {})
        details = selection.get("selectionDetails") or {}
        for it in details.get("items") or []:
            if it.get("asin"):
                asins.append(it["asin"])
        token = (details.get("pagination") or {}).get("nextToken")
        if not token:
            break
        time.sleep(0.3)
    return asins


def pull_promo_maps(marketplace_id, now):
    path = "/promotions/2025-12-01/promotions?marketplaceIds=%s" % marketplace_id
    st, body = auth.sp_get(path)
    if st != 200:
        raise RuntimeError("searchPromotions HTTP %s: %s" % (st, body[:200]))
    promos = json.loads(body).get("promotions") or []
    coupon_map, deal_map = {}, {}
    live = [p for p in promos if _is_live(p, now)]
    print("[INFO] 促销 %d，当前生效 %d" % (len(promos), len(live)))
    for promo in live:
        ptype = promo.get("promotionType")
        discount = ((promo.get("benefit") or {}).get("discount") or {})
        info = {
            "promotion_id": promo.get("promotionId"),
            "discount_type": discount.get("type"),          # PERCENTAGE_OFF / AMOUNT_OFF
            "percent_off": _f(discount.get("percentOff")),
            "amount_off": _f(discount.get("amountOff")),
        }
        targets = _get_selection_asins(promo, marketplace_id)
        target_map = None
        if ptype == "COUPON":
            target_map = coupon_map
        elif ptype in ("DEAL", "PRICE_DISCOUNT", "BASKET_BUILDING"):
            # PRICE_DISCOUNT/BASKET_BUILDING 直接改价，归 Deal 类
            target_map = deal_map
        if target_map is None:
            continue
        for asin in targets:
            target_map.setdefault(asin, []).append(info)
        time.sleep(0.3)
    return coupon_map, deal_map


# ------------------------------------------------------------------------------
# 4) Fees：按净价 base 估佣金/FBA
# ------------------------------------------------------------------------------
def estimate_fees(asin, base, marketplace_id, currency):
    body = {"FeesEstimateRequest": {
        "MarketplaceId": marketplace_id,
        "Identifier": "snap-1",
        "IsAmazonFulfilled": True,
        "PriceToEstimateFees": {"ListingPrice": {"Amount": base, "CurrencyCode": currency}},
    }}
    path = "/products/fees/v0/items/%s/feesEstimate" % urllib.parse.quote(asin, safe="")
    st, resp = auth.sp_post(path, payload=body)
    if st != 200:
        raise RuntimeError("fees HTTP %s: %s" % (st, resp[:160]))
    est = (((json.loads(resp).get("payload") or {}).get("FeesEstimateResult") or {})
           .get("FeesEstimate") or {})
    referral = fba = None
    for detail in est.get("FeeDetailList") or []:
        ftype = detail.get("FeeType") or ""
        amount = _f(((detail.get("FinalFee") or {}).get("Amount")))
        if amount is None:
            continue
        low = ftype.lower()
        if "referral" in low:
            referral = amount
        elif "fba" in low or "fulfillment" in low:
            fba = (fba or 0) + amount
    return referral, fba


# ------------------------------------------------------------------------------
# 主流程
# ------------------------------------------------------------------------------
def run(marketplace, store_id):
    mconf = MARKETPLACES[marketplace]
    marketplace_id, currency, with_points = mconf["id"], mconf["currency"], mconf["points"]
    local_day = _local_day(mconf["tz"])
    now = _now()

    listing_map = pull_listing_map(marketplace_id)
    print("[INFO] listing 报告 ASIN %d" % len(listing_map))
    asins = list(listing_map.keys())

    pricing_map = pull_pricing_map(asins, marketplace_id, with_points)
    coupon_map, deal_map = pull_promo_maps(marketplace_id, now)

    records = []
    for asin in asins:
        try:
            lm = listing_map.get(asin) or {}
            pr = pricing_map.get(asin) or {}
            regular = pr.get("regular")
            current = pr.get("buybox") if pr.get("buybox") is not None else regular
            points_fee = pr.get("points_fee") or 0

            coupons = coupon_map.get(asin) or []
            deals = deal_map.get(asin) or []
            has_coupon = len(coupons) > 0
            has_deal = len(deals) > 0
            state = "A" if (has_deal and has_coupon) else ("B" if has_deal else "C")

            # P：Deal 时 current 即 Deal 价；否则页面售价
            P = current or 0
            # Coupon 金额：百分比用 P 换算，固定金额直接取
            c_amount = 0
            c_type = c_percent = None
            if coupons:
                cp = coupons[0]
                c_type = cp["discount_type"]
                if cp["percent_off"] is not None:
                    c_percent = cp["percent_off"] / 100.0
                    c_amount = _r2(c_percent * P)
                elif cp["amount_off"] is not None:
                    c_amount = _r2(cp["amount_off"])

            base = _r2(P - c_amount - (points_fee if with_points else 0))
            referral, fba = estimate_fees(asin, base, marketplace_id, currency)

            records.append({
                "day": local_day,
                "store_id": store_id,
                "marketplace": marketplace,
                "asin": asin,
                "sku": lm.get("sku"),
                "listing_status": lm.get("listing_status"),
                "regular_price": _r2(regular) if regular is not None else None,
                "current_price": _r2(P),
                "has_deal": has_deal,
                "has_coupon": has_coupon,
                "state": state,
                "coupon_discount_type": c_type,
                "coupon_percent": c_percent,
                "coupon_amount": _r2(c_amount),
                "points_fee": _r2(points_fee),
                "net_base": base,
                "referral_fee": _r2(referral) if referral is not None else None,
                "fba_fee": _r2(fba) if fba is not None else None,
                "promotion_ids": [x["promotion_id"] for x in (coupons + deals)],
                "fetched_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            })
        except Exception as e:
            print("[WARN] %s 快照失败: %s" % (asin, str(e)[:160]))

    if not records:
        print("[INFO] 无记录")
        return
    path, n = _append(records, marketplace)
    print("[OK] %d 条 -> %s" % (n, path))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--marketplace", default="US", choices=list(MARKETPLACES.keys()))
    ap.add_argument("--store-id", type=int, default=1)
    args = ap.parse_args()
    run(args.marketplace, args.store_id)


if __name__ == "__main__":
    main()
