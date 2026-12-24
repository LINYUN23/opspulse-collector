#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 订单指标同步：jsonl -> RDS ops_sales_metrics
表：ops_sales_metrics(day text, buyer_type text, unit_count int, order_item_count int,
    order_count int, average_unit_price numeric, total_sales numeric, currency text,
    fetched_at text, PRIMARY KEY (day, buyer_type))
最新批次去重：同一日+买家类型只保留最新采集行。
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
    base = os.path.join(DATA_ROOT, "sales_api")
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
        CREATE TABLE IF NOT EXISTS ops_sales_metrics (
            day text NOT NULL,
            buyer_type text NOT NULL,
            unit_count int,
            order_item_count int,
            order_count int,
            average_unit_price numeric,
            total_sales numeric,
            currency text,
            fetched_at text,
            PRIMARY KEY (day, buyer_type)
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
                day = (r.get("interval") or "")[:10]
                if not day:
                    continue
                buyer = r.get("buyer_type") or "All"
                cur.execute("""
                    INSERT INTO ops_sales_metrics
                        (day, buyer_type, unit_count, order_item_count, order_count,
                         average_unit_price, total_sales, currency, fetched_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (day, buyer_type) DO UPDATE SET
                        unit_count=EXCLUDED.unit_count, order_item_count=EXCLUDED.order_item_count,
                        order_count=EXCLUDED.order_count,
                        average_unit_price=EXCLUDED.average_unit_price,
                        total_sales=EXCLUDED.total_sales, currency=EXCLUDED.currency,
                        fetched_at=EXCLUDED.fetched_at
                """, (
                    day, buyer,
                    r.get("unit_count"), r.get("order_item_count"), r.get("order_count"),
                    r.get("average_unit_price"), r.get("total_sales"), r.get("currency"),
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                ))
                total += 1
    conn.commit()
    cur.execute("SELECT COUNT(*) FROM ops_sales_metrics")
    rows = cur.fetchone()[0]
    conn.close()
    print("synced=%d rows, files=%d, table_total=%d" % (total, len(files), rows))
    return total


if __name__ == "__main__":
    env = load_env()
    try:
        ingest(env)
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(1)
