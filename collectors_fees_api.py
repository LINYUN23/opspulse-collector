#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse FBA 费用估算采集器（Product Fees API v0 getMyFeesEstimateForASIN）
- 对 ops_pricing 每个 ASIN 用当前 BuyBox 价估算 FBA 费用（佣金/FBA/配送等明细）
- 落盘 /opt/opspulse/data/fees_api/<YYYYMMDD>/<ts>.jsonl
"""
import json
import os
import sys
import time
import urllib.parse
import auth

MARKETPLACE = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
ENV_PATH = "/opt/opspulse/collector/.env"


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "fees_api", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


def load_env():
    env = {}
    if not os.path.exists(ENV_PATH):
        print("[ERROR] %s 不存在" % ENV_PATH)
        sys.exit(1)
    with open(ENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def get_asins_with_price():
    env = load_env()
    import psycopg2
    conn = psycopg2.connect(host=env.get("RDS_HOST"), port=env.get("RDS_PORT", "5432"),
                            dbname=env.get("RDS_DB"), user=env.get("RDS_USER"),
                            password=env.get("RDS_PASSWORD"), connect_timeout=15)
    cur = conn.cursor()
    cur.execute("""
        SELECT DISTINCT ON (asin) asin, sku, COALESCE(buybox_price, list_price, price) AS price
        FROM ops_pricing WHERE asin IS NOT NULL AND asin <> ''
        ORDER BY asin, fetched_at DESC
    """)
    out = [(r[0], r[1], r[2]) for r in cur.fetchall()]
    conn.close()
    return out


def estimate(asin, price):
    price = float(price) if price is not None else 0.0
    body = {"FeesEstimateRequest": {
        "MarketplaceId": MARKETPLACE,
        "Identifier": "ops-1",
        "IsAmazonFulfilled": True,
        "PriceToEstimateFees": {"ListingPrice": {"Amount": price, "CurrencyCode": "USD"}}
    }}
    path = "/products/fees/v0/items/%s/feesEstimate" % urllib.parse.quote(asin, safe="")
    st, resp = auth.sp_post(path, headers={"content-type": "application/json"},
                            payload=json.dumps(body))
    if st != 200:
        raise RuntimeError("feesEstimate(%s) HTTP %s: %s" % (asin, st, resp[:300]))
    d = json.loads(resp)
    est = ((d.get("payload") or {}).get("FeesEstimateResult") or {}).get("FeesEstimate") or {}
    total = (est.get("TotalFeesEstimate") or {})
    return {
        "asin": asin,
        "price": price,
        "time_of_estimation": est.get("TimeOfFeesEstimation"),
        "total_fees": total.get("Amount"),
        "currency": total.get("CurrencyCode"),
        "fees_detail": est.get("FeeDetailList") or [],
        "other_fees": est.get("OtherFees") or [],
    }


def run():
    items = get_asins_with_price()
    print("[INFO] %d 个 ASIN 待估算" % len(items))
    records, fail = [], 0
    for asin, sku, price in items:
        try:
            r = estimate(asin, price if price else 0)
            r["sku"] = sku
            records.append(r)
            print("[OK] %s (%s) price=%s total=%s" % (asin, sku, price, r["total_fees"]))
        except Exception as e:
            fail += 1
            print("[WARN] %s: %s" % (asin, str(e)[:160]))
        time.sleep(0.3)
    if records:
        path, n = _append(records)
        print("[OK] %d 条 -> %s（失败 %d）" % (n, path, fail))
        return {"fees_api": "%d 条 -> %s" % (n, path)}
    print("[INFO] 无记录")
    return {"fees_api": "0 条"}


if __name__ == "__main__":
    try:
        for k, v in run().items():
            print("%-12s %s" % (k, v))
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(0)
