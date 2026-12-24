#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
每日 Offer 快照同步：JSONL -> RDS ops_daily_offer_snapshot（opspulse 库）
回扫当天（可 --days 覆盖），按 (day, store_id, asin) upsert，一天多跑以最新为准。
"""
import argparse
import json
import os
import time
import urllib.request

ENV_PATH = "/opt/opspulse/collector/.env"
DATA_ROOT = "/opt/opspulse/data"
SNAP_API = "daily_snapshot"
PRICE_TRIGGER_URL = "http://127.0.0.1:8080/sp/internal/price-trigger"

COLS = [
    "marketplace", "sku", "listing_status", "regular_price", "current_price",
    "has_deal", "has_coupon", "state", "coupon_discount_type", "coupon_percent",
    "coupon_amount", "points_fee", "net_base", "referral_fee", "fba_fee",
    "promotion_ids", "fetched_at",
]

DDL = """
CREATE TABLE IF NOT EXISTS ops_daily_offer_snapshot (
    day                  text NOT NULL,
    store_id             integer NOT NULL,
    asin                 text NOT NULL,
    marketplace          text,
    sku                  text,
    listing_status       text,
    regular_price        numeric(12,2),
    current_price        numeric(12,2),
    has_deal             boolean NOT NULL DEFAULT false,
    has_coupon           boolean NOT NULL DEFAULT false,
    state                text,
    coupon_discount_type text,
    coupon_percent       numeric(9,4),
    coupon_amount        numeric(12,2),
    points_fee           numeric(12,2),
    net_base             numeric(12,2),
    referral_fee         numeric(12,2),
    fba_fee              numeric(12,2),
    promotion_ids        text,
    fetched_at           text,
    PRIMARY KEY (day, store_id, asin)
);
CREATE INDEX IF NOT EXISTS idx_daily_snap_store_day
    ON ops_daily_offer_snapshot (store_id, day);
"""


def load_env():
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def collect_files(days):
    files = []
    base = os.path.join(DATA_ROOT, SNAP_API)
    if not os.path.isdir(base):
        return files
    for mk in os.listdir(base):
        mkbase = os.path.join(base, mk)
        if not os.path.isdir(mkbase):
            continue
        for d in range(days + 1):
            daydir = os.path.join(mkbase, time.strftime("%Y%m%d", time.gmtime(time.time() - d * 86400)))
            if os.path.isdir(daydir):
                for fn in sorted(os.listdir(daydir)):
                    if fn.endswith(".jsonl"):
                        files.append(os.path.join(daydir, fn))
    return files


def ingest(days):
    import psycopg2
    env = load_env()
    conn = psycopg2.connect(host=env.get("RDS_HOST"), port=env.get("RDS_PORT", "5432"),
                            dbname=env.get("RDS_DB"), user=env.get("RDS_USER"),
                            password=env.get("RDS_PASSWORD"), connect_timeout=15)
    cur = conn.cursor()
    cur.execute(DDL)
    conn.commit()

    placeholders = ",".join(["%s", "%s", "%s"] + ["%s"] * len(COLS))
    col_list = ",".join(["day", "store_id", "asin"] + COLS)
    updates = ",".join("%s=EXCLUDED.%s" % (c, c) for c in COLS)
    sql = ("INSERT INTO ops_daily_offer_snapshot (%s) VALUES (%s) "
           "ON CONFLICT (day, store_id, asin) DO UPDATE SET %s"
           % (col_list, placeholders, updates))

    total = 0
    for path in collect_files(days):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            vals = [r["day"], r["store_id"], r["asin"]]
            for c in COLS:
                v = r.get(c)
                if c == "promotion_ids":
                    v = json.dumps(v or [], ensure_ascii=False)
                vals.append(v)
            cur.execute(sql, vals)
            total += 1
    conn.commit()
    cur.execute("SELECT count(*) FROM ops_daily_offer_snapshot")
    table_total = cur.fetchone()[0]
    conn.close()
    print("upserted=%d, table_total=%d" % (total, table_total))
    trigger_price(env)


def trigger_price(env):
    # 快照同步完成后回调价格触发：Node 侧自行判断售价是否变化，无变化不产生写入
    token = env.get("SP_TRIGGER_TOKEN", "")
    if not token:
        return
    try:
        req = urllib.request.Request(PRICE_TRIGGER_URL, data=b"{}",
                                     headers={"Content-Type": "application/json",
                                              "Authorization": "Bearer " + token})
        urllib.request.urlopen(req, timeout=60)
    except Exception as e:
        print("[WARN] price-trigger 回调失败: %s" % e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=0)
    args = ap.parse_args()
    ingest(args.days)


if __name__ == "__main__":
    main()
