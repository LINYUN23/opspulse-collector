#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P4-A 卖家反馈同步器（契约 §6.2）
================================================================================
本地落盘 JSONL -> 火山 RDS 表 ops_feedback。模式照抄 sync_rds.py（不修改原文件）：
  - fcntl flock 防并发（独立锁文件 /tmp/opspulse_sync_feedback.lock）
  - iter_files(since_hours=48) 增量扫描 /opt/opspulse/data/feedback/
  - per-file try/except + rollback，单文件失败不中断其它文件
  - 幂等主键 (source_file, line_no)，ON CONFLICT DO UPDATE
  - 业务键去重：同一 order_id 仅保留 source_file 最新一行（契约 §6.2 去重键 order_id）
  - 整行原文存 data JSONB，不丢字段；建表后 GRANT SELECT TO app_reader
表结构（契约 §6.2，无 seller_name / status 列 —— 官方报告不含）：
  ops_feedback(source_file, line_no, data, feedback_date, order_id, rating,
              comment, response_text, last_updated)
================================================================================
"""
import fcntl
import glob
import json
import os
import socket
import sys
import time
import traceback

# 防并发：同一时刻只允许一个本 pipeline 同步实例
_LOCK_FILE = open("/tmp/opspulse_sync_feedback.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 feedback sync 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "feedback")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")
API_DIR = "feedback"

DDL = """
CREATE TABLE IF NOT EXISTS ops_feedback (
    source_file    TEXT NOT NULL,
    line_no        INT  NOT NULL,
    data           JSONB NOT NULL,
    feedback_date  TEXT,
    order_id       TEXT,
    rating         INT,
    comment        TEXT,
    response_text  TEXT,
    last_updated   TEXT,
    ingested_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE INDEX IF NOT EXISTS idx_ops_feedback_order_id ON ops_feedback(order_id);
CREATE INDEX IF NOT EXISTS idx_ops_feedback_rating ON ops_feedback(rating);
"""

GRANT_SQL = "GRANT SELECT ON ops_feedback TO app_reader;"

UPSERT_SQL = """
INSERT INTO ops_feedback
    (source_file, line_no, data, feedback_date, order_id, rating, comment, response_text, last_updated)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (source_file, line_no) DO UPDATE SET
    data = EXCLUDED.data,
    feedback_date = EXCLUDED.feedback_date,
    order_id = EXCLUDED.order_id,
    rating = EXCLUDED.rating,
    comment = EXCLUDED.comment,
    response_text = EXCLUDED.response_text,
    last_updated = EXCLUDED.last_updated,
    ingested_at = now()
"""

# 业务键去重：同一 order_id 只保留 source_file 最新（文件名含时间戳）的一行
DEDUP_SQL = """
DELETE FROM ops_feedback WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY order_id ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_feedback
        WHERE order_id IS NOT NULL AND order_id <> ''
    ) t WHERE rn > 1
);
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
    """返回 (相对路径, 绝对路径)，按日期/文件名排序；只取最近 since_hours 小时的新文件。"""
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
        rec.get("feedback_date"),
        rec.get("order_id"),
        rec.get("rating"),
        rec.get("comment"),
        rec.get("response_text"),
        rec.get("last_updated"),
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
        print("[WARN] data/feedback 目录下最近 48h 无 JSONL 文件")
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
                    cur.execute(UPSERT_SQL, build_row(rel, line_no, rec))
                    inserted += 1
            conn.commit()
            total += inserted
            print("[OK] %s: 处理 %d 行 (跳过 %d)" % (rel, inserted, skipped))
        except Exception as e:
            conn.rollback()
            print("[WARN] %s: 失败跳过: %s" % (rel, e))

    # 业务键去重（order_id 保留最新）
    try:
        cur.execute(DEDUP_SQL)
        conn.commit()
    except Exception as e:
        print("[WARN] 去重跳过: %s" % str(e)[:200])

    cur.execute("SELECT count(*) FROM ops_feedback")
    n = cur.fetchone()[0]
    print("[CHECK] ops_feedback: %d 行" % n)
    conn.close()
    print("[DONE] feedback 同步完成，本次写入 %d 行" % total)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
