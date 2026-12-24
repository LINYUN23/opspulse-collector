#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
财务交易 -> gross_monthly_rows（store_id=1，多店架构可扩展）
- 交易 item 按类型归到 SKU 行数量/金额桶；账号级费用按标准 label 归 fee 行
- 广告费 ad_fee 取 gross_ad_costs 发票口径（不用交易里的 ProductAdsPayment）
- 采购成本(L/M)与月度汇率(Z)当前无数据源，留空；公式列由前端计算
- ON CONFLICT upsert，幂等可重跑
"""
import psycopg2, os
from decimal import Decimal
from collections import defaultdict

ENV = {}
for path in ['/etc/rankpulse-api.env', '/opt/opspulse/collector/.env']:
    for line in open(path):
        line = line.strip()
        if line and '=' in line and not line.startswith('#'):
            k, v = line.split('=', 1)
            ENV.setdefault(k.strip(), v.strip().strip("\"").strip("\x27"))

STORE, OWNER = 1, 1

def fee_label(path):
    p = path.lower()
    if 'longtermstorage' in p: return '长期仓储费'
    if 'storagebilling' in p or 'hrrnonapparel' in p: return '仓储费'
    if 'inboundconvenience' in p: return '入库及配送费'
    if 'fbadisposal' in p: return '退货移除处理费'
    if 'subscription' in p: return '月度订阅费'
    if 'dealparticipation' in p or 'dealperformance' in p: return '优惠券促销费'
    return '平台其它手续费'

def find_leaf(item, name):
    stack = list(item.get('breakdowns') or [])
    while stack:
        n = stack.pop()
        if n.get('breakdownType') == name:
            return Decimal(str((n.get('breakdownAmount') or {}).get('currencyAmount') or 0))
        stack.extend(n.get('breakdowns') or [])
    return Decimal('0')

# ---- 1. 解析交易 ----
ops = psycopg2.connect(host='127.0.0.1', port=15432, dbname='opspulse',
                       user=ENV['OPS_DB_USER'], password=ENV['OPS_DB_PASSWORD'])
oc = ops.cursor()
oc.execute('SELECT posted_date, transaction_type, data FROM ops_transactions ORDER BY posted_date')

sku = defaultdict(lambda: defaultdict(Decimal))   # (ym, sku) -> bucket
sku_q = defaultdict(lambda: defaultdict(int))
fee = defaultdict(Decimal)                        # (ym, label) -> amount

for posted, ttype, d in oc.fetchall():
    ym = posted.strftime('%Y-%m')
    for item in d.get('items') or []:
        if ttype in ('ProductAdsPayment', 'Transfer', 'DebtRecovery'):
            continue
        total = Decimal(str((item.get('totalAmount') or {}).get('currencyAmount') or 0))
        ctx = next((x for x in (item.get('contexts') or [])
                    if x.get('contextType') == 'ProductContext'), None)
        s = ctx.get('sku') if ctx else None
        q = int(ctx.get('quantityShipped') or 0) if ctx else 0

        if not s:
            for b1 in item.get('breakdowns') or []:
                t1 = b1.get('breakdownType')
                kids = b1.get('breakdowns')
                if not kids:
                    fee[(ym, fee_label(t1))] += Decimal(
                        str((b1.get('breakdownAmount') or {}).get('currencyAmount') or 0))
                else:
                    for b2 in kids:
                        fee[(ym, fee_label(t1 + '/' + b2.get('breakdownType')))] += Decimal(
                            str((b2.get('breakdownAmount') or {}).get('currencyAmount') or 0))
            continue

        k = (ym, s)
        if ttype == 'Shipment':
            sku_q[k]['B'] += q; sku[k]['O'] += total
            sku[k]['X'] += find_leaf(item, 'OurPricePrincipal')
        elif ttype == 'Refund':
            sku_q[k]['I'] += q; sku[k]['P'] += total
        elif ttype == 'FBAInventoryReimbursement':
            sku_q[k]['F'] += q; sku_q[k]['G'] += q; sku[k]['Q'] += total
        elif ttype == 'FBAReversedReimbursement':
            sku_q[k]['F'] -= q; sku_q[k]['G'] -= q; sku[k]['Q'] += total
        elif ttype == 'RemovalShipment':
            sku[k]['R'] += total
oc.close(); ops.close()

# ---- 2. 发票口径广告费并入 ----
at = psycopg2.connect(host='127.0.0.1', port=15432, dbname='amazontracker',
                      user=ENV['RDS_INTERNAL_USER'], password=ENV['RDS_INTERNAL_PASSWORD'])
ac = at.cursor()
ac.execute("""SELECT month, sku, sum(amount) FROM gross_ad_costs
              WHERE store_id=%s GROUP BY 1,2""", (STORE,))
for ym, s, amt in ac.fetchall():
    if s:
        sku[(ym, s)]['T'] += amt
    else:
        fee[(ym, '其它广告相关费用')] += amt

# ---- 3. 写库（sku / fee / total）----
def upsert(month, kind, s, label, vals):
    cols = ['normal_orders', 'refund_qty', 'damage_comp_qty', 'total_comp_qty',
            'order_amount', 'refund_amount', 'comp_amount', 'clearance_revenue',
            'ad_fee', 'sales_revenue']
    ac.execute(f"""INSERT INTO gross_monthly_rows
        (owner_user_id, store_id, month, row_kind, sku, label,
         normal_orders, refund_qty, damage_comp_qty, total_comp_qty,
         order_amount, refund_amount, comp_amount, clearance_revenue,
         ad_fee, sales_revenue)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (owner_user_id, store_id, month, row_kind, sku, label) DO UPDATE SET
          normal_orders=EXCLUDED.normal_orders, refund_qty=EXCLUDED.refund_qty,
          damage_comp_qty=EXCLUDED.damage_comp_qty, total_comp_qty=EXCLUDED.total_comp_qty,
          order_amount=EXCLUDED.order_amount, refund_amount=EXCLUDED.refund_amount,
          comp_amount=EXCLUDED.comp_amount, clearance_revenue=EXCLUDED.clearance_revenue,
          ad_fee=EXCLUDED.ad_fee, sales_revenue=EXCLUDED.sales_revenue""",
        (OWNER, STORE, month, kind, s, label,
         vals.get('B'), vals.get('I'), vals.get('F'), vals.get('G'),
         vals.get('O'), vals.get('P'), vals.get('Q'), vals.get('R'),
         vals.get('T'), vals.get('X')))

# 重建前缓存用户手填成本（unit_cost/ship_unit_cost），DELETE 后按 (month,sku) 回填，避免 cron 重跑丢成本
ac.execute("""SELECT month, sku, unit_cost, ship_unit_cost FROM gross_monthly_rows
              WHERE store_id=%s AND row_kind='sku'
                AND (unit_cost IS NOT NULL OR ship_unit_cost IS NOT NULL)""", (STORE,))
saved_cost = {(r[0], r[1]): (r[2], r[3]) for r in ac.fetchall()}
print('缓存已填成本 SKU 数:', len(saved_cost))

# 先删后插：唯一约束含可空列（sku/label 为 NULL 时不参与去重），靠整店重删保证幂等
ac.execute('DELETE FROM gross_monthly_rows WHERE store_id=%s', (STORE,))
print('清空旧月表行:', ac.rowcount)

months = sorted(set(k[0] for k in sku) | set(k[0] for k in fee))
for ym in months:
    # SKU 行
    for (m, s), v in sorted(sku.items()):
        if m != ym: continue
        merged = defaultdict(Decimal, {**v, **{k: Decimal(str(qv)) for k, qv in sku_q[(m, s)].items()}})
        upsert(ym, 'sku', s, None, merged)
    # fee 行
    for (m, label), amt in sorted(fee.items()):
        if m != ym: continue
        ac.execute("""INSERT INTO gross_monthly_rows
            (owner_user_id, store_id, month, row_kind, sku, label, order_amount)
            VALUES (%s,%s,%s,'fee',NULL,%s,%s)
            ON CONFLICT (owner_user_id, store_id, month, row_kind, sku, label) DO UPDATE SET
              order_amount=EXCLUDED.order_amount""",
            (OWNER, STORE, ym, label, amt))
    # total 行（金额汇总）
    ac.execute("""SELECT COALESCE(sum(order_amount),0), COALESCE(sum(refund_amount),0),
                          COALESCE(sum(comp_amount),0), COALESCE(sum(clearance_revenue),0),
                          COALESCE(sum(ad_fee),0), COALESCE(sum(sales_revenue),0)
                   FROM gross_monthly_rows WHERE store_id=%s AND month=%s
                     AND row_kind IN ('sku','fee')""", (STORE, ym))
    o, p, q, r, t, x = ac.fetchone()
    ac.execute("""INSERT INTO gross_monthly_rows
        (owner_user_id, store_id, month, row_kind, sku, label,
         order_amount, refund_amount, comp_amount, clearance_revenue, ad_fee, sales_revenue)
        VALUES (%s,%s,%s,'total',NULL,NULL,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (owner_user_id, store_id, month, row_kind, sku, label) DO UPDATE SET
          order_amount=EXCLUDED.order_amount, refund_amount=EXCLUDED.refund_amount,
          comp_amount=EXCLUDED.comp_amount, clearance_revenue=EXCLUDED.clearance_revenue,
          ad_fee=EXCLUDED.ad_fee, sales_revenue=EXCLUDED.sales_revenue""",
        (OWNER, STORE, ym, o, p, q, r, t, x))
    print('%s total: 订单款=%.2f 退款=%.2f 赔偿=%.2f 清货=%.2f 广告=%.2f 销售额=%.2f'
          % (ym, o, p, q, r, t, x))

# 汇率主表 gross_fx_rates 回填到本月所有行（本脚本不产生汇率，避免重跑后 fx_rate 丢失）
ac.execute("""UPDATE gross_monthly_rows g SET fx_rate=f.rate_to_cny
              FROM gross_fx_rates f
              WHERE f.owner_user_id=g.owner_user_id AND f.currency='USD'
                AND f.month=g.month AND g.store_id=%s""", (STORE,))
print('汇率回填行数:', ac.rowcount)

# 回填重建前缓存的用户手填成本到同名 SKU 行（sku 非空，可按 month+sku 可靠匹配）
restored = 0
for (m, s), (uc, suc) in saved_cost.items():
    ac.execute("""UPDATE gross_monthly_rows SET unit_cost=%s, ship_unit_cost=%s, updated_at=now()
                  WHERE store_id=%s AND row_kind='sku' AND month=%s AND sku=%s""",
               (uc, suc, STORE, m, s))
    restored += ac.rowcount
print('成本回填行数:', restored)

at.commit()
ac.execute('SELECT row_kind, count(*) FROM gross_monthly_rows GROUP BY 1 ORDER BY 1')
print('\n入库行数:', ac.fetchall())
ac.close(); at.close()
