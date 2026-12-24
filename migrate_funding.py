#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
平台资金管理 · 建表迁移（幂等，可重复执行）
在 opspulse 库新建：
  1) ops_fund_balances  扁平化余额快照（每店每账户/市场/类型/币种唯一，upsert 覆盖最新）
  2) ops_payouts        转出记录（历史 + 预计排期统一表，(store_id,payout_id) 唯一）
  3) ops_fund_sync_state 每店同步状态（成功时间/数据时间/错误/次数）
执行：/opt/opspulse/collector/.venv/bin/python migrate_funding.py
"""
import os
import psycopg2

ENV_PATH = "/opt/opspulse/collector/.env"
for line in open(ENV_PATH, encoding="utf-8"):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k, v.strip().strip('"').strip("'"))

DDL = [
    # 1) 扁平化余额
    """
    CREATE TABLE IF NOT EXISTS ops_fund_balances (
        id               BIGSERIAL PRIMARY KEY,
        store_id         BIGINT NOT NULL,
        seller_id        TEXT,
        account_type     TEXT NOT NULL,
        marketplace_id   TEXT NOT NULL,
        balance_type     TEXT NOT NULL,
        currency_code    TEXT NOT NULL,
        amount           NUMERIC(18,2) NOT NULL DEFAULT 0,
        last_updated_time TIMESTAMPTZ,
        as_of_date       DATE,
        ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (store_id, account_type, marketplace_id, balance_type, currency_code)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_ofb_store ON ops_fund_balances(store_id)",
    "CREATE INDEX IF NOT EXISTS idx_ofb_lookup ON ops_fund_balances(store_id, marketplace_id, balance_type)",

    # 2) 转出记录（历史 + 预计）
    """
    CREATE TABLE IF NOT EXISTS ops_payouts (
        id                 BIGSERIAL PRIMARY KEY,
        store_id           BIGINT NOT NULL,
        payout_id          TEXT NOT NULL,
        is_expected        BOOLEAN NOT NULL DEFAULT false,
        payout_type        TEXT,
        status             TEXT NOT NULL,
        amount             NUMERIC(18,2),
        currency_code      TEXT,
        creation_date      TIMESTAMPTZ,
        scheduled_date     TIMESTAMPTZ,
        paid_date          TIMESTAMPTZ,
        period_start       DATE,
        period_end         DATE,
        account_tail       TEXT,
        payment_method     TEXT,
        payment_rail       TEXT,
        trace_id           TEXT,
        failure_reason     TEXT,
        status_history     JSONB,
        related_identifiers JSONB,
        data               JSONB NOT NULL,
        ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (store_id, payout_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_op_store_status ON ops_payouts(store_id, status, scheduled_date)",
    "CREATE INDEX IF NOT EXISTS idx_op_dates ON ops_payouts(store_id, creation_date)",

    # 3) 同步状态
    """
    CREATE TABLE IF NOT EXISTS ops_fund_sync_state (
        store_id        BIGINT PRIMARY KEY,
        seller_id       TEXT,
        last_success_at TIMESTAMPTZ,
        last_data_time  TIMESTAMPTZ,
        last_error      TEXT,
        run_count       BIGINT NOT NULL DEFAULT 0,
        updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
]

conn = psycopg2.connect(
    host=os.environ["RDS_HOST"], port=int(os.environ["RDS_PORT"]),
    dbname="opspulse", user=os.environ["RDS_USER"],
    password=os.environ["RDS_PASSWORD"])
conn.autocommit = True
cur = conn.cursor()
for stmt in DDL:
    cur.execute(stmt)
    print("OK:", stmt.strip().split("\n")[0][:80])

cur.execute("""SELECT table_name FROM information_schema.tables
               WHERE table_schema='public' AND table_name IN
               ('ops_fund_balances','ops_payouts','ops_fund_sync_state')
               ORDER BY table_name""")
print("\n已创建表:", [r[0] for r in cur.fetchall()])
conn.close()
