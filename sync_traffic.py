#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse Sales and Traffic by SKU 同步：jsonl -> RDS ops_sku_traffic
表：ops_sku_traffic(day text, asin text, sku text, title text, units_ordered int,
    ordered_product_sales numeric, total_order_items int, sessions int, page_views int,
    buybox_pct numeric, unit_session_pct numeric, fetched_at text, PRIMARY KEY (day, asin))
sku/title 由 ops_catalog 按 asin 回填（优先子体行）；未匹配的 ASIN 保留 NULL，App 显示 ASIN 兜底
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
    # 直接扫描全部日期目录（目录名即日期，不依赖时间推算，避免时区/边界漏扫）
    files = []
    base = os.path.join(DATA_ROOT, "traffic")
    if not os.path.isdir(base):
        return files
    for name in sorted(os.listdir(base)):
        d = os.path.join(base, name)
        if os.path.isdir(d):
            for fn in sorted(os.listdir(d)):
                if fn.endswith(".jsonl"):
                    files.append(os.path.join(d, fn))
    return files


def ingest(env, days=DEFAULT_DAYS):
    import psycopg2
    conn = psycopg2.connect(host=env.get("RDS_HOST"), port=env.get("RDS_PORT", "5432"),
                            dbname=env.get("RDS_DB"), user=env.get("RDS_USER"),
                            password=env.get("RDS_PASSWORD"), connect_timeout=15)
    conn.autocommit = False
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ops_sku_traffic (
            day text NOT NULL,
            store_id bigint NOT NULL DEFAULT 1,
            asin text NOT NULL,
            sku text,
            title text,
            units_ordered int,
            ordered_product_sales numeric,
            total_order_items int,
            sessions int,
            page_views int,
            buybox_pct numeric,
            unit_session_pct numeric,
            browser_sessions int,
            browser_page_views int,
            mobile_app_sessions int,
            mobile_app_page_views int,
            fetched_at text,
            PRIMARY KEY (day, store_id, asin)
        )""")
    # 旧表补列（幂等）
    cur.execute("ALTER TABLE ops_sku_traffic ADD COLUMN IF NOT EXISTS store_id bigint")
    for col in ("browser_sessions", "browser_page_views", "mobile_app_sessions", "mobile_app_page_views"):
        cur.execute("ALTER TABLE ops_sku_traffic ADD COLUMN IF NOT EXISTS %s int" % col)
    for role in ("opspulse_report", "opspulse_rw"):
        try:
            cur.execute("GRANT SELECT ON ops_sku_traffic TO %s" % role)
        except Exception:
            pass
    conn.commit()

    files = collect_files(days)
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
                day = (r.get("day") or "")[:10]
                asin = (r.get("asin") or "").strip()
                if not day or not asin:
                    continue
                store_id = r.get("_store_id")
                try:
                    store_id = int(store_id) if store_id not in (None, "", "None") else 1
                except (TypeError, ValueError):
                    store_id = 1
                try:
                    cur.execute("""
                        INSERT INTO ops_sku_traffic
                            (day, store_id, asin, units_ordered, ordered_product_sales, total_order_items,
                             sessions, page_views, buybox_pct, unit_session_pct,
                             browser_sessions, browser_page_views,
                             mobile_app_sessions, mobile_app_page_views, fetched_at)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (day, store_id, asin) DO UPDATE SET
                            units_ordered = EXCLUDED.units_ordered,
                            ordered_product_sales = EXCLUDED.ordered_product_sales,
                            total_order_items = EXCLUDED.total_order_items,
                            sessions = EXCLUDED.sessions,
                            page_views = EXCLUDED.page_views,
                            buybox_pct = EXCLUDED.buybox_pct,
                            unit_session_pct = EXCLUDED.unit_session_pct,
                            browser_sessions = EXCLUDED.browser_sessions,
                            browser_page_views = EXCLUDED.browser_page_views,
                            mobile_app_sessions = EXCLUDED.mobile_app_sessions,
                            mobile_app_page_views = EXCLUDED.mobile_app_page_views,
                            fetched_at = EXCLUDED.fetched_at
                    """, (day, store_id, asin,
                          r.get("units_ordered"), r.get("ordered_product_sales"),
                          r.get("total_order_items"), r.get("sessions"),
                          r.get("page_views"), r.get("buybox_pct"),
                          r.get("unit_session_pct"),
                          r.get("browser_sessions"), r.get("browser_page_views"),
                          r.get("mobile_app_sessions"), r.get("mobile_app_page_views"),
                          time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())))
                    total += 1
                except Exception as e:
                    print("[WARN] upsert 失败 %s/%s: %s" % (day, asin, e))
    # 回填 sku/title（ops_catalog 按 asin，优先子体行）
    cur.execute("""
        UPDATE ops_sku_traffic t SET sku = c.sku, title = c.title
        FROM (SELECT DISTINCT ON (asin) asin, sku, title
              FROM ops_catalog
              WHERE asin IS NOT NULL AND asin <> ''
              ORDER BY asin, (is_parent = 't'), sku) c
        WHERE c.asin = t.asin AND t.sku IS NULL
    """)
    conn.commit()
    print("[OK] 写入/更新 %d 条；SKU 回填完成" % total)


if __name__ == "__main__":
    try:
        days = int(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_DAYS
        env = load_env()
        ingest(env, days)
    except Exception as e:
        import traceback
        traceback.print_exc()
        sys.exit(1)
