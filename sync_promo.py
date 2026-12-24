#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse P2-B 同步器：/opt/opspulse/data/promos/<YYYYMMDD>/*.jsonl -> RDS 表 ops_promos
模式照抄 sync_rds.py：
- fcntl flock 防并发（独立锁文件）
- iter_files(since_hours=48) 增量扫描
- 幂等主键 (source_file, line_no)；业务去重键 promotion_id（部分唯一索引），跨轮 UPSERT
- per-file try/except + rollback；整行原文落 data JSONB
DDL 严格按契约 §3.2；建表后 GRANT SELECT ON ops_promos TO app_reader。
"""
import os
import sys
import json
import fcntl
import time
import traceback
import socket

_LOCK_FILE = open("/tmp/opspulse_sync_promo.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 sync_promo 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "promos")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS ops_promos (
    source_file    TEXT NOT NULL,
    line_no        INT  NOT NULL,
    data           JSONB NOT NULL,
    promotion_id   TEXT,
    marketplace_id TEXT,
    status         TEXT,
    promotion_type TEXT,
    coupon_type    TEXT,
    title          TEXT,
    start_date     TEXT,
    end_date       TEXT,
    budget_amount  NUMERIC,
    benefit        JSONB,
    selection      JSONB,
    issues         JSONB,
    last_updated   TEXT,
    ingested_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_ops_promos_promotion_id
    ON ops_promos(promotion_id) WHERE promotion_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_ops_promos_status ON ops_promos(status);
CREATE INDEX IF NOT EXISTS idx_ops_promos_type ON ops_promos(promotion_type);
"""

GRANT_SQL = "GRANT SELECT ON ops_promos TO app_reader"

UPSERT_SQL = """
INSERT INTO ops_promos
    (source_file, line_no, data, promotion_id, marketplace_id, status, promotion_type,
     coupon_type, title, start_date, end_date, budget_amount, benefit, selection,
     issues, last_updated)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (promotion_id) WHERE promotion_id IS NOT NULL DO UPDATE SET
    data           = EXCLUDED.data,
    marketplace_id = EXCLUDED.marketplace_id,
    status         = EXCLUDED.status,
    promotion_type = EXCLUDED.promotion_type,
    coupon_type    = EXCLUDED.coupon_type,
    title          = EXCLUDED.title,
    start_date     = EXCLUDED.start_date,
    end_date       = EXCLUDED.end_date,
    budget_amount  = EXCLUDED.budget_amount,
    benefit        = EXCLUDED.benefit,
    selection      = EXCLUDED.selection,
    issues         = EXCLUDED.issues,
    last_updated   = EXCLUDED.last_updated,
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


def _jsonb(v):
    if v is None:
        return None
    return json.dumps(v, ensure_ascii=False)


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
                out.append(("promos/%s/%s" % (day, fn), fp))
    return out


def build_row(rel, line_no, rec):
    return (
        rel, line_no, json.dumps(rec, ensure_ascii=False),
        rec.get("promotion_id"),
        rec.get("marketplace_id"),
        rec.get("status"),
        rec.get("promotion_type"),
        rec.get("coupon_type"),
        rec.get("title"),
        rec.get("start_date"),
        rec.get("end_date"),
        _num(rec.get("budget_amount")),
        _jsonb(rec.get("benefit")),
        _jsonb(rec.get("selection")),
        _jsonb(rec.get("issues")),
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
        print("[WARN] data/promos 目录下没有最近 48 小时的 JSONL 文件（链路降级/无促销时属正常）")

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

    cur.execute("SELECT count(*) FROM ops_promos")
    n = cur.fetchone()[0]
    print("[CHECK] ops_promos: %d 行（本次新增/更新 %d）" % (n, total_inserted))
    conn.close()
    print("[DONE] promos 同步完成")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
