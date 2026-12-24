#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 退货分析 本地 JSONL -> 火山 RDS 同步器（P3 / 契约 §4.2，自包含）
模式照抄 sync_rds.py：
  - fcntl flock 防并发（独立锁文件，不与其它链路共用）
  - iter_files(since_hours=48) 只增量扫描 /opt/opspulse/data/returns
  - 幂等主键 (source_file, line_no)，ON CONFLICT DO UPDATE
  - per-file try/except + rollback；整行原文落 data JSONB（license-plate-number 等未建列字段不丢）
  - 建表后 GRANT SELECT ON ops_returns TO app_reader
凭证只从 /opt/opspulse/collector/.env 读取。
"""
import os
import sys
import json
import fcntl
import time
import traceback
import socket

# 防并发：本链路独立锁，避免与其它 sync 实例/ crontab 撞车
_LOCK_FILE = open("/tmp/opspulse_sync_returns.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 returns sync 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "returns")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS ops_returns (
    source_file            TEXT NOT NULL,
    line_no                INT  NOT NULL,
    data                   JSONB NOT NULL,
    return_date            TEXT,
    order_id               TEXT,
    sku                    TEXT,
    asin                   TEXT,
    fnsku                  TEXT,
    product_name           TEXT,
    quantity               INT,
    fulfillment_center_id  TEXT,
    detailed_disposition   TEXT,
    reason                 TEXT,
    status                 TEXT,
    customer_comments      TEXT,
    ingested_at            TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE INDEX IF NOT EXISTS idx_ops_returns_order_id ON ops_returns(order_id);
CREATE INDEX IF NOT EXISTS idx_ops_returns_sku ON ops_returns(sku);
CREATE INDEX IF NOT EXISTS idx_ops_returns_date ON ops_returns(return_date);
CREATE INDEX IF NOT EXISTS idx_ops_returns_status ON ops_returns(status);
"""

# 业务键 (order_id, sku, return_date) 跨文件去重：重复拉取时只保留 source_file 最新（文件名含时间戳）
DEDUP_SQL = """
DELETE FROM ops_returns WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (
                   PARTITION BY order_id, sku, COALESCE(return_date, '')
                   ORDER BY source_file DESC, line_no DESC
               ) rn
        FROM ops_returns
    ) t WHERE rn > 1
);
"""

UPSERT_SQL = """
INSERT INTO ops_returns
    (store_id, source_file, line_no, data,
     return_date, order_id, sku, asin, fnsku, product_name, quantity,
     fulfillment_center_id, detailed_disposition, reason, status, customer_comments)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (source_file, line_no) DO UPDATE SET
    store_id = EXCLUDED.store_id,
    data = EXCLUDED.data,
    return_date = EXCLUDED.return_date,
    order_id = EXCLUDED.order_id,
    sku = EXCLUDED.sku,
    asin = EXCLUDED.asin,
    fnsku = EXCLUDED.fnsku,
    product_name = EXCLUDED.product_name,
    quantity = EXCLUDED.quantity,
    fulfillment_center_id = EXCLUDED.fulfillment_center_id,
    detailed_disposition = EXCLUDED.detailed_disposition,
    reason = EXCLUDED.reason,
    status = EXCLUDED.status,
    customer_comments = EXCLUDED.customer_comments,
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


def _int(v):
    try:
        if v in (None, "", "None"):
            return None
        return int(float(v))
    except (TypeError, ValueError):
        return None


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
                rel = "returns/%s/%s" % (day, fn)
                out.append((rel, fp))
    return out


def build_row(rel, line_no, rec):
    store_id = rec.get("_store_id")
    try:
        store_id = int(store_id) if store_id not in (None, "", "None") else 1
    except (TypeError, ValueError):
        store_id = 1
    return (
        store_id,
        rel, line_no, json.dumps(rec, ensure_ascii=False),
        rec.get("return_date") or None,
        rec.get("order_id") or None,
        rec.get("sku") or None,
        rec.get("asin") or None,
        rec.get("fnsku") or None,
        rec.get("product_name") or None,
        _int(rec.get("quantity")),
        rec.get("fulfillment_center_id") or None,
        rec.get("detailed_disposition") or None,
        rec.get("reason") or None,
        rec.get("status") or None,
        rec.get("customer_comments") or None,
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
        cur.execute("GRANT SELECT ON ops_returns TO app_reader")
    except Exception as e:
        print("[WARN] GRANT app_reader 跳过: %s" % str(e)[:200])
    conn.commit()

    files = iter_files()
    if not files:
        print("[WARN] data/returns 目录下没有增量 JSONL 文件")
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

    cur.execute("SELECT count(*) FROM ops_returns")
    n = cur.fetchone()[0]
    print("[CHECK] ops_returns: %d 行" % n)
    conn.close()
    print("[DONE] returns 同步完成，本次写入 %d 行" % total)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
