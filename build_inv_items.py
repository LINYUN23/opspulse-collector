#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""库存/目录 -> inv_items（store_id=1，可扩展多店）
- 每个 SKU 取最新库存快照：fba_qty=可售, inbound_qty=在途三项
- 产品名/ASIN 合并 ops_catalog；unit_cost 无数据源留空
- ON CONFLICT (owner,store,sku)，sku 非空，幂等可重跑
"""
import psycopg2, os
from decimal import Decimal

ENV = {}
for path in ['/etc/rankpulse-api.env', '/opt/opspulse/collector/.env']:
    for line in open(path):
        line = line.strip()
        if line and '=' in line and not line.startswith('#'):
            k, v = line.split('=', 1)
            ENV.setdefault(k.strip(), v.strip().strip("\"").strip("\x27"))

STORE, OWNER = 1, 1

ops = psycopg2.connect(host='127.0.0.1', port=15432, dbname='opspulse',
                       user=ENV['OPS_DB_USER'], password=ENV['OPS_DB_PASSWORD'])
oc = ops.cursor()

# catalog 产品信息（每 sku 取 fetched_at 最新）
oc.execute('SELECT sku, asin, title, price, fetched_at FROM ops_catalog ORDER BY fetched_at')
cat = {}
for sku, asin, title, price, ft in oc.fetchall():
    cat[sku] = {'asin': asin, 'title': title, 'price': price}

# 库存快照（每 sku 取 lastUpdatedTime 最新）
oc.execute('SELECT data FROM ops_inventory')
latest = {}
for (d,) in oc.fetchall():
    sku = d.get('sellerSku')
    if not sku:
        continue
    lu = d.get('lastUpdatedTime') or ''
    if sku not in latest or lu > (latest[sku].get('lastUpdatedTime') or ''):
        latest[sku] = d
oc.close(); ops.close()

at = psycopg2.connect(host='127.0.0.1', port=15432, dbname='amazontracker',
                      user=ENV['RDS_INTERNAL_USER'], password=ENV['RDS_INTERNAL_PASSWORD'])
ac = at.cursor()

for sku, d in sorted(latest.items()):
    det = d.get('inventoryDetails') or {}
    fba = int(det.get('fulfillableQuantity') or 0)
    inbound = (int(det.get('inboundShippedQuantity') or 0)
               + int(det.get('inboundWorkingQuantity') or 0)
               + int(det.get('inboundReceivingQuantity') or 0))
    # 过滤占位/随机码：零库存且不在真实产品目录(catalog)的 SKU 不入库，避免 inv_items 累积无用 SKU
    if fba == 0 and inbound == 0 and sku not in cat:
        continue
    info = cat.get(sku, {})
    asin = info.get('asin') or d.get('asin')
    name = info.get('title') or d.get('productName')
    total = int(d.get('totalQuantity') or 0)
    note = d.get('condition')
    ac.execute("""INSERT INTO inv_items
        (owner_user_id, store_id, sku, asin, product_name,
         fba_qty, inbound_qty, local_qty, unit_cost, note)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (owner_user_id, store_id, sku) DO UPDATE SET
          asin=EXCLUDED.asin, product_name=EXCLUDED.product_name,
          fba_qty=EXCLUDED.fba_qty, inbound_qty=EXCLUDED.inbound_qty,
          note=EXCLUDED.note""",
        (OWNER, STORE, sku, asin, name, fba, inbound, 0, None, note))

at.commit()
ac.execute('SELECT count(*) FROM inv_items')
print('inv_items 行数:', ac.fetchone()[0])
ac.execute("""SELECT sku, fba_qty, inbound_qty, asin FROM inv_items
               ORDER BY fba_qty DESC, sku""")
print('\n库存明细:')
for r in ac.fetchall():
    print('  %-16s 可售=%-4s 在途=%-4s %s' % r)
ac.close(); at.close()
