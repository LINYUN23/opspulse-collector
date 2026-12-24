#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse FBA 费用估算同步：jsonl -> RDS ops_fees_api
表：ops_fees_api(source_file, line_no, asin, sku, price, time_of_estimation,
    total_fees, currency, fees_detail jsonb, other_fees jsonb, fetched_at)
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
    base = os.path.join(DATA_ROOT, "fees_api")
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
        CREATE TABLE IF NOT EXISTS ops_fees_api (
            source_file text NOT NULL,
            line_no int NOT NULL,
            asin text,
            sku text,
            price numeric,
            time_of_estimation text,
            total_fees numeric,
            currency text,
            fees_detail jsonb,
            other_fees jsonb,
            fetched_at text,
            PRIMARY KEY (source_file, line_no)
        )""")
    conn.commit()
    files = collect_files()
    total = 0
    for path in files:
        fn = os.path.basename(path)
        with open(path, "r", encoding="utf-8") as f:
            for line_no, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                cur.execute("""
                    INSERT INTO ops_fees_api
                        (source_file, line_no, asin, sku, price, time_of_estimation,
                         total_fees, currency, fees_detail, other_fees, fetched_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (source_file, line_no) DO UPDATE SET
                        asin=EXCLUDED.asin, sku=EXCLUDED.sku, price=EXCLUDED.price,
                        time_of_estimation=EXCLUDED.time_of_estimation,
                        total_fees=EXCLUDED.total_fees, currency=EXCLUDED.currency,
                        fees_detail=EXCLUDED.fees_detail, other_fees=EXCLUDED.other_fees,
                        fetched_at=EXCLUDED.fetched_at
                """, (
                    fn, line_no,
                    r.get("asin"), r.get("sku"), r.get("price"),
                    r.get("time_of_estimation"), r.get("total_fees"), r.get("currency"),
                    json.dumps(r.get("fees_detail") or [], ensure_ascii=False),
                    json.dumps(r.get("other_fees") or [], ensure_ascii=False),
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                ))
                total += 1
    conn.commit()
    cur.execute("SELECT COUNT(*) FROM ops_fees_api")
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
