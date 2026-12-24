#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
库存相关表 · store_id 多店铺迁移（幂等，可重复执行）
  1) 给 ops_inventory/ops_catalog/ops_shipments/ops_returns/ops_sku_traffic 加 store_id
  2) 历史数据回填默认店铺 1，随后设 NOT NULL
  3) ops_sku_traffic 主键 (day,asin) -> (day,store_id,asin)
  4) 各表 store_id 索引
执行：/usr/bin/python3 migrate_inventory_store.py
"""
import psycopg2

ENV_PATH = "/opt/opspulse/collector/.env"
env = {}
for line in open(ENV_PATH):
    line = line.rstrip("\n")
    if line.startswith("RDS_") and "=" in line:
        k, v = line.split("=", 1)
        env[k] = v

TABLES = ["ops_inventory", "ops_catalog", "ops_shipments", "ops_returns", "ops_sku_traffic"]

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

# 3) ops_sku_traffic 主键变更
cur.execute("""SELECT 1 FROM information_schema.table_constraints
               WHERE table_name='ops_sku_traffic' AND constraint_name='ops_sku_traffic_pkey'
                 AND constraint_type='PRIMARY KEY'""")
if cur.fetchone():
    cur.execute("ALTER TABLE ops_sku_traffic DROP CONSTRAINT ops_sku_traffic_pkey")
    print("dropped old traffic pkey")
cur.execute("""SELECT 1 FROM information_schema.table_constraints
               WHERE table_name='ops_sku_traffic' AND constraint_name='ops_sku_traffic_pkey'""")
if not cur.fetchone():
    cur.execute("ALTER TABLE ops_sku_traffic ADD CONSTRAINT ops_sku_traffic_pkey PRIMARY KEY (day, store_id, asin)")
    print("added new traffic pkey (day, store_id, asin)")

# 4) 索引
for t in TABLES:
    cur.execute("CREATE INDEX IF NOT EXISTS idx_%s_store ON %s(store_id)" % (t, t))
print("OK indexes")

# 5) NOT NULL
for t in TABLES:
    cur.execute("ALTER TABLE %s ALTER COLUMN store_id SET NOT NULL" % t)
    print("NOT NULL:", t)

# 校验
for t in TABLES:
    cur.execute("SELECT COUNT(*) FROM %s WHERE store_id IS NULL" % t)
    print(t, "null store_id rows =", cur.fetchone()[0])
conn.close()
print("\nDONE")
