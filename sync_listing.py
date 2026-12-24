#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P4-B Listing 状态同步器（契约 §8.2）
================================================================================
本地落盘 JSONL -> 火山 RDS 表 ops_listing_status。模式照抄 sync_rds.py（不修改原文件）：
  - fcntl flock 防并发（独立锁文件 /tmp/opspulse_sync_listing.lock）
  - iter_files(since_hours=48) 增量扫描 /opt/opspulse/data/listing_status/
  - per-file try/except + rollback，单文件失败不中断其它文件
  - 整行原文存 data JSONB，不丢字段
  - 快照 UPSERT：去重键 sku（契约 §8.2），ON CONFLICT (sku) DO UPDATE 覆盖旧快照；
    source_file / line_no 作为审计追溯列保留（契约 §0 通用约定）
  - 建表后 GRANT SELECT TO app_reader
表结构（契约 §8.2）：
  ops_listing_status(source_file, line_no, data, sku, asin, status, is_suppressed,
                     suppressed_reason, issue_error_count, issue_warning_count, checked_at)
================================================================================
"""
import fcntl
import json
import os
import socket
import sys
import time
import traceback

_LOCK_FILE = open("/tmp/opspulse_sync_listing.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 listing sync 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "listing_status")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")
API_DIR = "listing_status"

DDL = """
CREATE TABLE IF NOT EXISTS ops_listing_status (
    source_file         TEXT NOT NULL,
    line_no             INT  NOT NULL,
    data                JSONB NOT NULL,
    sku                 TEXT PRIMARY KEY,
    asin                TEXT,
    status              TEXT,
    is_suppressed       BOOLEAN,
    suppressed_reason   TEXT,
    issue_error_count   INT,
    issue_warning_count INT,
    checked_at          TIMESTAMPTZ,
    ingested_at         TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ops_listing_status_suppressed ON ops_listing_status(is_suppressed);
CREATE INDEX IF NOT EXISTS idx_ops_listing_status_asin ON ops_listing_status(asin);
"""

GRANT_SQL = "GRANT SELECT ON ops_listing_status TO app_reader;"

UPSERT_SQL = """
INSERT INTO ops_listing_status
    (source_file, line_no, data, sku, asin, status, is_suppressed, suppressed_reason,
     issue_error_count, issue_warning_count, checked_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (sku) DO UPDATE SET
    source_file = EXCLUDED.source_file,
    line_no = EXCLUDED.line_no,
    data = EXCLUDED.data,
    asin = EXCLUDED.asin,
    status = EXCLUDED.status,
    is_suppressed = EXCLUDED.is_suppressed,
    suppressed_reason = EXCLUDED.suppressed_reason,
    issue_error_count = EXCLUDED.issue_error_count,
    issue_warning_count = EXCLUDED.issue_warning_count,
    checked_at = EXCLUDED.checked_at,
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
                out.append(("%s/%s/%s" % (API_DIR, day, fn), fp))
    return out


def build_row(rel, line_no, rec):
    return (
        rel,
        line_no,
        json.dumps(rec, ensure_ascii=False),
        rec.get("sku"),
        rec.get("asin"),
        rec.get("status"),
        bool(rec.get("is_suppressed")) if rec.get("is_suppressed") is not None else None,
        rec.get("suppressed_reason"),
        rec.get("issue_error_count"),
        rec.get("issue_warning_count"),
        rec.get("checked_at"),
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
        print("[ERROR] 需要 psycopg2（系统 /usr/bin/python3 已安装）")
        sys.exit(1)

    socket.setdefaulttimeout(120)
    conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=password,
                            connect_timeout=20, options="-c statement_timeout=120000")
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute(DDL)
    try:
        cur.execute(GRANT_SQL)
    except Exception as e:
        print("[WARN] GRANT app_reader 跳过: %s" % str(e)[:200])
    conn.commit()

    files = iter_files()
    if not files:
        print("[WARN] data/listing_status 目录下最近 48h 无 JSONL 文件")
    total = 0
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
                    if not rec.get("sku"):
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

    cur.execute("SELECT count(*) FROM ops_listing_status")
    n = cur.fetchone()[0]
    print("[CHECK] ops_listing_status: %d 行" % n)
    conn.close()
    print("[DONE] listing_status 同步完成，本次写入 %d 行" % total)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
