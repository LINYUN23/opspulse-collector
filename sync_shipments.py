#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 货件 / 在途 本地 JSONL -> 火山 RDS 同步器（P3 / 契约 §5.2，自包含）
模式照抄 sync_rds.py：
  - fcntl flock 防并发（独立锁文件）
  - iter_files(since_hours=48) 只增量扫描 /opt/opspulse/data/shipments
  - 幂等主键 (source_file, line_no)，ON CONFLICT DO UPDATE
  - per-file try/except + rollback；整行原文落 data JSONB；items 独立 JSONB 列
  - 业务去重键 shipment_id（UPSERT 语义：同货件只留最新一次快照）
  - 建表后 GRANT SELECT ON ops_shipments TO app_reader
凭证只从 /opt/opspulse/collector/.env 读取。
"""
import os
import sys
import json
import fcntl
import time
import traceback
import socket

_LOCK_FILE = open("/tmp/opspulse_sync_shipments.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 shipments sync 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "shipments")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS ops_shipments (
    source_file              TEXT NOT NULL,
    line_no                  INT  NOT NULL,
    data                     JSONB NOT NULL,
    shipment_id              TEXT,
    shipment_name            TEXT,
    destination_fc           TEXT,
    shipment_status          TEXT,
    label_prep_type          TEXT,
    shipment_creation_date   TEXT,
    estimated_arrival        TEXT,
    last_updated             TEXT,
    items                    JSONB,
    ingested_at              TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE INDEX IF NOT EXISTS idx_ops_shipments_id ON ops_shipments(shipment_id);
CREATE INDEX IF NOT EXISTS idx_ops_shipments_status ON ops_shipments(shipment_status);
CREATE INDEX IF NOT EXISTS idx_ops_shipments_updated ON ops_shipments(last_updated);
"""

# 业务键 shipment_id 跨文件去重：状态/明细更新重复拉取时只保留 source_file 最新（文件名含时间戳）
DEDUP_SQL = """
DELETE FROM ops_shipments WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (
                   PARTITION BY shipment_id
                   ORDER BY source_file DESC, line_no DESC
               ) rn
        FROM ops_shipments
        WHERE shipment_id IS NOT NULL
    ) t WHERE rn > 1
);
"""

UPSERT_SQL = """
INSERT INTO ops_shipments
    (store_id, source_file, line_no, data,
     shipment_id, shipment_name, destination_fc, shipment_status, label_prep_type,
     shipment_creation_date, estimated_arrival, last_updated, items)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (source_file, line_no) DO UPDATE SET
    store_id = EXCLUDED.store_id,
    data = EXCLUDED.data,
    shipment_id = EXCLUDED.shipment_id,
    shipment_name = EXCLUDED.shipment_name,
    destination_fc = EXCLUDED.destination_fc,
    shipment_status = EXCLUDED.shipment_status,
    label_prep_type = EXCLUDED.label_prep_type,
    shipment_creation_date = EXCLUDED.shipment_creation_date,
    estimated_arrival = EXCLUDED.estimated_arrival,
    last_updated = EXCLUDED.last_updated,
    items = EXCLUDED.items,
    ingested_at = now()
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


def iter_files(since_hours=48):
    """返回 (相对路径, 绝对路径) 列表，按 日期/文件名 排序；只取最近 since_hours 小时的新文件"""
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
                rel = "shipments/%s/%s" % (day, fn)
                out.append((rel, fp))
    return out


def build_row(rel, line_no, rec):
    items = rec.get("items") or []
    if not isinstance(items, list):
        items = []
    store_id = rec.get("_store_id")
    try:
        store_id = int(store_id) if store_id not in (None, "", "None") else 1
    except (TypeError, ValueError):
        store_id = 1
    return (
        store_id,
        rel, line_no, json.dumps(rec, ensure_ascii=False),
        rec.get("shipment_id"),
        rec.get("shipment_name"),
        rec.get("destination_fc"),
        rec.get("shipment_status"),
        rec.get("label_prep_type"),
        rec.get("shipment_creation_date"),
        rec.get("estimated_arrival"),
        rec.get("last_updated"),
        json.dumps(items, ensure_ascii=False),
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
        cur.execute("GRANT SELECT ON ops_shipments TO app_reader")
    except Exception as e:
        print("[WARN] GRANT app_reader 跳过: %s" % str(e)[:200])
    conn.commit()

    files = iter_files()
    if not files:
        print("[WARN] data/shipments 目录下没有增量 JSONL 文件")
    total = 0
    for rel, abs_path in files:
        inserted = skipped = 0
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
            total += inserted
            print("[OK] %s: 处理 %d 行 (跳过 %d)" % (rel, inserted, skipped))
        except Exception as e:
            conn.rollback()
            print("[WARN] %s: 失败跳过: %s" % (rel, e))

    try:
        cur.execute(DEDUP_SQL)
        conn.commit()
    except Exception as e:
        print("[WARN] 业务键去重跳过: %s" % str(e)[:200])

    cur.execute("SELECT count(*) FROM ops_shipments")
    n = cur.fetchone()[0]
    print("[CHECK] ops_shipments: %d 行" % n)
    conn.close()
    print("[DONE] shipments 同步完成，本次写入 %d 行" % total)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
