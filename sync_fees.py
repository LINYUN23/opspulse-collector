#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse P2-A 同步器：/opt/opspulse/data/fees/<YYYYMMDD>/*.jsonl -> RDS 表 ops_fees
模式照抄 sync_rds.py：
- fcntl flock 防并发（独立锁文件，不与其他 pipeline 抢同一把锁）
- iter_files(since_hours=48) 增量扫描
- 幂等主键 (source_file, line_no)，ON CONFLICT DO UPDATE
- per-file try/except + rollback；整行原文落 data JSONB
DDL 严格按契约 §2.2；建表后 GRANT SELECT ON ops_fees TO app_reader。
"""
import os
import sys
import json
import fcntl
import time
import traceback
import socket

_LOCK_FILE = open("/tmp/opspulse_sync_fees.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 sync_fees 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "fees")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS ops_fees (
    source_file    TEXT NOT NULL,
    line_no        INT  NOT NULL,
    data           JSONB NOT NULL,
    asin           TEXT,
    sku            TEXT,
    marketplace_id TEXT,
    item_price     NUMERIC,
    commission     NUMERIC,
    fba_fee        NUMERIC,
    shipping_fee   NUMERIC,
    other_fee      NUMERIC,
    total_fees     NUMERIC,
    currency       TEXT,
    fetched_at     TIMESTAMPTZ,
    ingested_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE INDEX IF NOT EXISTS idx_ops_fees_sku ON ops_fees(sku);
CREATE INDEX IF NOT EXISTS idx_ops_fees_asin ON ops_fees(asin);
CREATE INDEX IF NOT EXISTS idx_ops_fees_fetched ON ops_fees(fetched_at);
"""

GRANT_SQL = "GRANT SELECT ON ops_fees TO app_reader"

UPSERT_SQL = """
INSERT INTO ops_fees
    (source_file, line_no, data, asin, sku, marketplace_id, item_price,
     commission, fba_fee, shipping_fee, other_fee, total_fees, currency, fetched_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (source_file, line_no) DO UPDATE SET
    data           = EXCLUDED.data,
    asin           = EXCLUDED.asin,
    sku            = EXCLUDED.sku,
    marketplace_id= EXCLUDED.marketplace_id,
    item_price    = EXCLUDED.item_price,
    commission     = EXCLUDED.commission,
    fba_fee        = EXCLUDED.fba_fee,
    shipping_fee   = EXCLUDED.shipping_fee,
    other_fee      = EXCLUDED.other_fee,
    total_fees     = EXCLUDED.total_fees,
    currency       = EXCLUDED.currency,
    fetched_at     = EXCLUDED.fetched_at,
    ingested_at    = now()
"""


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


def _num(v):
    try:
        if v in (None, "", "None"):
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def iter_files(since_hours=48):
    cutoff = time.time() - since_hours * 3600
    out = []
    if not os.path.isdir(DATA_DIR):
        return out
    for day in sorted(os.listdir(DATA_DIR)):
        day_dir = os.path.join(DATA_DIR, day)
        if not os.path.isdir(day_dir):
            continue
        for fn in sorted(os.listdir(day_dir)):
            fp = os.path.join(day_dir, fn)
            if fn.endswith(".jsonl") and os.path.getmtime(fp) >= cutoff:
                out.append(("fees/%s/%s" % (day, fn), fp))
    return out


def build_row(rel, line_no, rec):
    return (
        rel, line_no, json.dumps(rec, ensure_ascii=False),
        rec.get("asin"),
        rec.get("sku"),
        rec.get("marketplace_id"),
        _num(rec.get("item_price")),
        _num(rec.get("commission")),
        _num(rec.get("fba_fee")),
        _num(rec.get("shipping_fee")),
        _num(rec.get("other_fee")),
        _num(rec.get("total_fees")),
        rec.get("currency"),
        rec.get("fetched_at"),
    )


def main():
    env = load_env()
    host = env.get("RDS_HOST")
    port = int(env.get("RDS_PORT", "5432"))
    db = env.get("RDS_DB")
    user = env.get("RDS_USER")
    password = env.get("RDS_PASSWORD")
    missing = [k for k, v in {"RDS_HOST": host, "RDS_DB": db, "RDS_USER": user, "RDS_PASSWORD": password}.items() if not v]
    if missing:
        print("[ERROR] .env 缺少 RDS 配置: %s" % ", ".join(missing))
        sys.exit(1)

    try:
        import psycopg2
    except ImportError:
        print("[ERROR] 需要 psycopg2")
        sys.exit(1)

    socket.setdefaulttimeout(120)
    conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=password,
                            connect_timeout=20, options="-c statement_timeout=120000")
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute(TABLE_DDL)
    try:
        cur.execute(GRANT_SQL)
    except Exception as e:
        print("[WARN] GRANT 跳过: %s" % str(e)[:200])
    conn.commit()

    files = iter_files(since_hours=48)
    if not files:
        print("[WARN] data/fees 目录下没有最近 48 小时的 JSONL 文件")

    total_inserted = 0
    for rel, abs_path in files:
        inserted = 0
        skipped = 0
        try:
            with open(abs_path, "r", encoding="utf-8") as f:
                for line_no, line in enumerate(f, start=1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        if not isinstance(rec, dict):
                            skipped += 1
                            continue
                    except json.JSONDecodeError:
                        skipped += 1
                        continue
                    cur.execute(UPSERT_SQL, build_row(rel, line_no, rec))
                    inserted += 1
            conn.commit()
            total_inserted += inserted
            print("[OK] %s: 处理 %d 行 (跳过 %d)" % (rel, inserted, skipped))
        except Exception as e:
            conn.rollback()
            print("[WARN] %s: 失败跳过: %s" % (rel, e))

    cur.execute("SELECT count(*) FROM ops_fees")
    n = cur.fetchone()[0]
    print("[CHECK] ops_fees: %d 行（本次新增/更新 %d）" % (n, total_inserted))
    conn.close()
    print("[DONE] fees 同步完成")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
