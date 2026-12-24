#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse Data Kiosk 同步：jsonl -> RDS ops_kiosk
表：ops_kiosk(day text, marketplace_id text, units_ordered int,
    ordered_product_sales numeric, total_order_items int, buyer_count int, currency text,
    page_views int, browser_page_views int, unit_session_pct numeric, buybox_pct numeric,
    fetched_at text, PRIMARY KEY (day, marketplace_id))
"""
import json
import os
import sys
import time

ENV_PATH = "/opt/opspulse/collector/.env"
DATA_ROOT = "/opt/opspulse/data"
DEFAULT_DAYS = 3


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


def collect_files(days=DEFAULT_DAYS):
    files = []
    base = os.path.join(DATA_ROOT, "kiosk")
    if not os.path.isdir(base):
        return files
    for day in range(days + 1):
        d = os.path.join(base, time.strftime("%Y%m%d", time.gmtime(time.time() - day * 86400)))
        if os.path.isdir(d):
            for fn in sorted(os.listdir(d)):
                if fn.endswith(".jsonl"):
                    files.append(os.path.join(d, fn))
    return files


def ingest(env):
    import psycopg2
    conn = psycopg2.connect(host=env.get("RDS_HOST"), port=env.get("RDS_PORT", "5432"),
                            dbname=env.get("RDS_DB"), user=env.get("RDS_USER"),
                            password=env.get("RDS_PASSWORD"), connect_timeout=15)
    conn.autocommit = False
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ops_kiosk (
            day text NOT NULL,
            marketplace_id text NOT NULL,
            units_ordered int,
            ordered_product_sales numeric,
            total_order_items int,
            buyer_count int,
            currency text,
            page_views int,
            browser_page_views int,
            unit_session_pct numeric,
            buybox_pct numeric,
            fetched_at text,
            PRIMARY KEY (day, marketplace_id)
        )""")
    conn.commit()
    files = collect_files()
    total = 0
    for path in files:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                day = (r.get("startDate") or "")[:10]
                if not day:
                    continue
                sales = r.get("sales") or {}
                traffic = r.get("traffic") or {}
                ops = sales.get("orderedProductSales") or {}
                cur.execute("""
                    INSERT INTO ops_kiosk
                        (day, marketplace_id, units_ordered, ordered_product_sales,
                         total_order_items, buyer_count, currency,
                         page_views, browser_page_views, unit_session_pct, buybox_pct, fetched_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (day, marketplace_id) DO UPDATE SET
                        units_ordered=EXCLUDED.units_ordered,
                        ordered_product_sales=EXCLUDED.ordered_product_sales,
                        total_order_items=EXCLUDED.total_order_items,
                        buyer_count=EXCLUDED.buyer_count, currency=EXCLUDED.currency,
                        page_views=EXCLUDED.page_views,
                        browser_page_views=EXCLUDED.browser_page_views,
                        unit_session_pct=EXCLUDED.unit_session_pct,
                        buybox_pct=EXCLUDED.buybox_pct, fetched_at=EXCLUDED.fetched_at
                """, (
                    day, r.get("marketplaceId") or MARKETPLACE_DEFAULT,
                    sales.get("unitsOrdered"), ops.get("amount"),
                    sales.get("totalOrderItems"), sales.get("buyerCount"),
                    ops.get("currencyCode"),
                    traffic.get("pageViews"), traffic.get("browserPageViews"),
                    traffic.get("unitSessionPercentage"), traffic.get("buyBoxPercentage"),
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                ))
                total += 1
    conn.commit()
    cur.execute("SELECT COUNT(*) FROM ops_kiosk")
    rows = cur.fetchone()[0]
    conn.close()
    print("synced=%d rows, files=%d, table_total=%d" % (total, len(files), rows))
    return total


MARKETPLACE_DEFAULT = "ATVPDKIKX0DER"

if __name__ == "__main__":
    env = load_env()
    try:
        ingest(env)
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(1)
