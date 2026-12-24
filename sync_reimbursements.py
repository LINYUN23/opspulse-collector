#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse FBA 赔偿 本地 JSONL -> 火山 RDS 同步器（自包含）
模式照抄 sync_returns.py：
  - fcntl flock 防并发（独立锁）
  - iter_files(since_hours=48) 增量扫描 /opt/opspulse/data/reimbursements
  - 幂等主键 (source_file, line_no)，ON CONFLICT DO UPDATE
  - 整行原文落 data JSONB；store_id 从记录 _store_id 读取（缺省 1）
  - 建表后 GRANT SELECT ON ops_reimbursements TO app_reader
端点查询按 reimbursement_id 去重（增量窗口重叠会产生跨文件重复）。
"""
import os
import sys
import json
import fcntl
import time
import traceback
import socket

_LOCK_FILE = open("/tmp/opspulse_sync_reimb.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 reimbursements sync 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data", "reimbursements")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS ops_reimbursements (
    source_file                     TEXT NOT NULL,
    line_no                         INT  NOT NULL,
    data                            JSONB NOT NULL,
    store_id                        INT NOT NULL DEFAULT 1,
    approval_date                   TEXT,
    reimbursement_id                TEXT,
    case_id                         TEXT,
    amazon_order_id                 TEXT,
    reason                          TEXT,
    sku                             TEXT,
    fnsku                           TEXT,
    asin                            TEXT,
    product_name                    TEXT,
    condition                       TEXT,
    currency_unit                   TEXT,
    amount_per_unit                 NUMERIC(14,2),
    amount_total                    NUMERIC(14,2),
    quantity_reimbursed_cash        INT,
    quantity_reimbursed_inventory   INT,
    quantity_reimbursed_total       INT,
    original_reimbursement_id       TEXT,
    original_reimbursement_type     TEXT,
    ingested_at                     TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
CREATE INDEX IF NOT EXISTS idx_ops_reimb_reimb_id ON ops_reimbursements(reimbursement_id);
CREATE INDEX IF NOT EXISTS idx_ops_reimb_sku ON ops_reimbursements(sku);
CREATE INDEX IF NOT EXISTS idx_ops_reimb_store ON ops_reimbursements(store_id);
CREATE INDEX IF NOT EXISTS idx_ops_reimb_approval ON ops_reimbursements(approval_date);
"""


def load_env():
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                if k.startswith("RDS_"):
                    env[k] = v.strip().strip('"').strip("'")
    return env


def connect(env):
    import psycopg2
    return psycopg2.connect(
        host=env.get("RDS_HOST", "127.0.0.1"),
        port=int(env.get("RDS_PORT", "15432")),
        dbname=env["RDS_DB"],
        user=env["RDS_USER"],
        password=env["RDS_PASSWORD"],
        connect_timeout=20,
    )


def iter_files(since_hours=48):
    if not os.path.isdir(DATA_DIR):
        return
    cutoff = time.time() - since_hours * 3600
    for root, _dirs, files in os.walk(DATA_DIR):
        for name in sorted(files):
            if not name.endswith(".jsonl"):
                continue
            path = os.path.join(root, name)
            try:
                if os.path.getmtime(path) < cutoff:
                    continue
            except OSError:
                continue
            yield path


def _to_int(v):
    try:
        return int(str(v).strip())
    except (ValueError, TypeError):
        return None


def _to_num(v):
    try:
        s = str(v).strip()
        return float(s) if s else None
    except (ValueError, TypeError):
        return None


def sync_file(conn, path):
    source_file = os.path.basename(path)
    rows = []
    with open(path, encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            rows.append((line_no, rec))
    if not rows:
        return 0

    sql = """
        INSERT INTO ops_reimbursements (
            source_file, line_no, data, store_id,
            approval_date, reimbursement_id, case_id, amazon_order_id, reason,
            sku, fnsku, asin, product_name, condition, currency_unit,
            amount_per_unit, amount_total,
            quantity_reimbursed_cash, quantity_reimbursed_inventory, quantity_reimbursed_total,
            original_reimbursement_id, original_reimbursement_type
        ) VALUES (
            %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s,
            %s, %s,
            %s, %s, %s,
            %s, %s
        )
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data=EXCLUDED.data,
            store_id=EXCLUDED.store_id,
            approval_date=EXCLUDED.approval_date,
            reimbursement_id=EXCLUDED.reimbursement_id,
            case_id=EXCLUDED.case_id,
            amazon_order_id=EXCLUDED.amazon_order_id,
            reason=EXCLUDED.reason,
            sku=EXCLUDED.sku,
            fnsku=EXCLUDED.fnsku,
            asin=EXCLUDED.asin,
            product_name=EXCLUDED.product_name,
            condition=EXCLUDED.condition,
            currency_unit=EXCLUDED.currency_unit,
            amount_per_unit=EXCLUDED.amount_per_unit,
            amount_total=EXCLUDED.amount_total,
            quantity_reimbursed_cash=EXCLUDED.quantity_reimbursed_cash,
            quantity_reimbursed_inventory=EXCLUDED.quantity_reimbursed_inventory,
            quantity_reimbursed_total=EXCLUDED.quantity_reimbursed_total,
            original_reimbursement_id=EXCLUDED.original_reimbursement_id,
            original_reimbursement_type=EXCLUDED.original_reimbursement_type,
            ingested_at=now()
    """
    values = []
    for line_no, rec in rows:
        store_id = _to_int(rec.get("_store_id")) or 1
        values.append((
            source_file, line_no, json.dumps(rec, ensure_ascii=False), store_id,
            rec.get("approval_date") or None,
            rec.get("reimbursement_id") or None,
            rec.get("case_id") or None,
            rec.get("amazon_order_id") or None,
            rec.get("reason") or None,
            rec.get("sku") or None,
            rec.get("fnsku") or None,
            rec.get("asin") or None,
            rec.get("product_name") or None,
            rec.get("condition") or None,
            rec.get("currency_unit") or None,
            _to_num(rec.get("amount_per_unit")),
            _to_num(rec.get("amount_total")),
            _to_int(rec.get("quantity_reimbursed_cash")),
            _to_int(rec.get("quantity_reimbursed_inventory")),
            _to_int(rec.get("quantity_reimbursed_total")),
            rec.get("original_reimbursement_id") or None,
            rec.get("original_reimbursement_type") or None,
        ))

    cur = conn.cursor()
    try:
        cur.executemany(sql, values)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(values)


def main():
    since = int(sys.argv[1]) if len(sys.argv) > 1 else 48
    env = load_env()
    conn = connect(env)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(TABLE_DDL)
    cur.execute("GRANT SELECT ON ops_reimbursements TO app_reader")
    conn.autocommit = False

    total_files = 0
    total_rows = 0
    failures = []
    for path in iter_files(since_hours=since):
        try:
            n = sync_file(conn, path)
            total_files += 1
            total_rows += n
            print("[OK] %s: %d 行" % (os.path.basename(path), n))
        except Exception as e:
            failures.append((path, str(e)))
            print("[WARN] 同步失败 %s: %s" % (path, e))
            traceback.print_exc()

    print("[DONE] 扫描 %d 个文件，写入 %d 行，失败 %d" % (total_files, total_rows, len(failures)))
    conn.close()
    if failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
