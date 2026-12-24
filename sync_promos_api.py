#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 官方促销同步：jsonl -> RDS ops_promos_api
表：ops_promos_api(source_file, line_no, promotion_id, tracking_id, marketplace_id,
    promotion_title, promotion_type, status, created_date, last_updated_date,
    schedule_start, schedule_end, event_id, selection_id, selection_type,
    upfront_fee, upfront_fee_frequency, variable_fee_pct, fee_cap_amount, fetched_at)
回扫 3 天。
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
    base = os.path.join(DATA_ROOT, "promos_api")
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
        CREATE TABLE IF NOT EXISTS ops_promos_api (
            source_file text NOT NULL,
            line_no int NOT NULL,
            promotion_id text,
            tracking_id text,
            marketplace_id text,
            promotion_title text,
            promotion_type text,
            status text,
            created_date text,
            last_updated_date text,
            schedule_start text,
            schedule_end text,
            event_id text,
            selection_id text,
            selection_type text,
            upfront_fee numeric,
            upfront_fee_frequency text,
            variable_fee_pct numeric,
            fee_cap_amount numeric,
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
                    INSERT INTO ops_promos_api
                        (source_file, line_no, promotion_id, tracking_id, marketplace_id,
                         promotion_title, promotion_type, status, created_date, last_updated_date,
                         schedule_start, schedule_end, event_id, selection_id, selection_type,
                         upfront_fee, upfront_fee_frequency, variable_fee_pct, fee_cap_amount, fetched_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (source_file, line_no) DO UPDATE SET
                        promotion_id=EXCLUDED.promotion_id, tracking_id=EXCLUDED.tracking_id,
                        marketplace_id=EXCLUDED.marketplace_id,
                        promotion_title=EXCLUDED.promotion_title,
                        promotion_type=EXCLUDED.promotion_type, status=EXCLUDED.status,
                        created_date=EXCLUDED.created_date, last_updated_date=EXCLUDED.last_updated_date,
                        schedule_start=EXCLUDED.schedule_start, schedule_end=EXCLUDED.schedule_end,
                        event_id=EXCLUDED.event_id, selection_id=EXCLUDED.selection_id,
                        selection_type=EXCLUDED.selection_type, upfront_fee=EXCLUDED.upfront_fee,
                        upfront_fee_frequency=EXCLUDED.upfront_fee_frequency,
                        variable_fee_pct=EXCLUDED.variable_fee_pct,
                        fee_cap_amount=EXCLUDED.fee_cap_amount, fetched_at=EXCLUDED.fetched_at
                """, (
                    fn, line_no,
                    r.get("promotion_id"), r.get("tracking_id"), r.get("marketplace_id"),
                    r.get("promotion_title"), r.get("promotion_type"), r.get("status"),
                    r.get("created_date"), r.get("last_updated_date"),
                    r.get("schedule_start"), r.get("schedule_end"), r.get("event_id"),
                    r.get("selection_id"), r.get("selection_type"),
                    r.get("upfront_fee"), r.get("upfront_fee_frequency"),
                    r.get("variable_fee_pct"), r.get("fee_cap_amount"),
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                ))
                total += 1
    conn.commit()
    cur.execute("SELECT COUNT(*) FROM ops_promos_api")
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
