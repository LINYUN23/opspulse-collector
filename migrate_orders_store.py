#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
订单表 · store_id 多店铺迁移（幂等，可重复执行）
  1) 给 ops_orders/ops_order_items 加 store_id
  2) 历史数据回填默认店铺 1，随后设 NOT NULL
  3) store_id 索引
执行：/usr/bin/python3 migrate_orders_store.py
"""
import psycopg2

ENV_PATH = "/opt/opspulse/collector/.env"
env = {}
for line in open(ENV_PATH):
    line = line.rstrip("\n")
    if line.startswith("RDS_") and "=" in line:
        k, v = line.split("=", 1)
        env[k] = v

TABLES = ["ops_orders", "ops_order_items"]

conn = psycopg2.connect(host=env["RDS_HOST"], port=int(env["RDS_PORT"]), dbname=env["RDS_DB"],
                        user=env["RDS_USER"], password=env["RDS_PASSWORD"])
conn.autocommit = True
cur = conn.cursor()

# 1) 加列
for t in TABLES:
    cur.execute("ALTER TABLE %s ADD COLUMN IF NOT EXISTS store_id BIGINT" % t)
    print("OK add column:", t)

# 2) 回填默认店铺 1
for t in TABLES:
    cur.execute("UPDATE %s SET store_id=1 WHERE store_id IS NULL" % t)
    print("backfill %s: %d rows" % (t, cur.rowcount))

# 3) 索引
for t in TABLES:
    cur.execute("CREATE INDEX IF NOT EXISTS idx_%s_store ON %s(store_id)" % (t, t))
print("OK indexes")

# 4) NOT NULL
for t in TABLES:
    cur.execute("ALTER TABLE %s ALTER COLUMN store_id SET NOT NULL" % t)
    print("NOT NULL:", t)

# 校验
for t in TABLES:
    cur.execute("SELECT store_id, count(*) FROM %s GROUP BY store_id" % t)
    print(t, dict(cur.fetchall()))
conn.close()
print("\nDONE")
