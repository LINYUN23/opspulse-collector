#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""验证 ad_channel 列与数据标记。"""
import os
import psycopg2

env = {}
with open("/opt/opspulse/collector/.env") as f:
    for line in f:
        if "=" in line and not line.startswith("#"):
            k, v = line.strip().split("=", 1)
            env[k] = v.strip().strip('"').strip("'")

conn = psycopg2.connect(host=env["RDS_HOST"], port=int(env["RDS_PORT"]),
                        dbname=env["RDS_DB"], user=env["RDS_USER"],
                        password=env["RDS_PASSWORD"], connect_timeout=20)
cur = conn.cursor()

print("=== 1. 哪些 ops_ads 表有 ad_channel 列 ===")
cur.execute("""SELECT table_name FROM information_schema.columns
               WHERE column_name='ad_channel' AND table_name LIKE 'ops_ads%'
               ORDER BY table_name""")
for (t,) in cur.fetchall():
    print("  ", t)

print("=== 2. 各表 ad_channel 分布 ===")
for t in ("ops_ads_daily", "ops_ads_keywords", "ops_ads_sku_daily", "ops_ads_purchased_daily"):
    cur.execute("SELECT ad_channel, count(*) FROM %s GROUP BY ad_channel" % t)
    print("  %s: %s" % (t, cur.fetchall()))

print("=== 3. daily 最近日期 channel 分布 ===")
cur.execute("""SELECT report_date, ad_channel, count(*) FROM ops_ads_daily
               GROUP BY report_date, ad_channel ORDER BY report_date DESC LIMIT 6""")
for r in cur.fetchall():
    print("  ", r)

print("=== 4. keywords 最近数据抽查（keyword/match/spend） ===")
cur.execute("""SELECT report_date, ad_channel, COALESCE(keyword,''), COALESCE(match_type,''),
                      impressions, clicks, spend
               FROM ops_ads_keywords WHERE report_date >= '2026-11-28'
               ORDER BY report_date DESC, spend DESC NULLS LAST LIMIT 10""")
for r in cur.fetchall():
    print("  ", r)

print("=== 5. sku 最近数据抽查（asin/sku） ===")
cur.execute("""SELECT report_date, ad_channel, COALESCE(asin,''), COALESCE(sku,''),
                      impressions, clicks, spend
               FROM ops_ads_sku_daily WHERE report_date >= '2026-11-28'
               ORDER BY report_date DESC, spend DESC NULLS LAST LIMIT 8""")
for r in cur.fetchall():
    print("  ", r)

conn.close()
print("=== 验证完成 ===")
