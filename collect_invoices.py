#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
涨脉 多店广告发票采集器（Ads API -> RDS amazontracker）
- 遍历 sp_amazon_auth 中 active 的 ads 授权，逐店独立换 token、独立写入（store_id 隔离）
- 归属月按发票 invoiceDate；发票头 upsert gross_ad_invoices；费用按月先删后插 gross_ad_costs（幂等）
- campaign->SKU 映射取自 opspulse productad 实体；账号级监管费 SKU 留空
- 校验：发票 campaign/费用合计与发票总额一致
"""
import sys, os, datetime
from decimal import Decimal
import psycopg2, requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

sys.path.insert(0, '/opt/opspulse/collector')

ENV = {}
for path in ['/etc/rankpulse-api.env', '/opt/opspulse/collector/.env']:
    for line in open(path):
        line = line.strip()
        if line and '=' in line and not line.startswith('#'):
            k, v = line.split('=', 1)
            ENV.setdefault(k.strip(), v.strip().strip("\"").strip("\x27"))
os.environ['AUTH_TOKEN_KEY'] = ENV['AUTH_TOKEN_KEY']
import token_crypto

sess = requests.Session()
retry = Retry(total=4, backoff_factor=1,
              status_forcelist=(429, 500, 502, 503, 504),
              allowed_methods=('GET', 'POST'))
sess.mount('https://', HTTPAdapter(max_retries=retry))


def D(x):
    return Decimal(str(x or 0))


# 监管费国家代码 -> 名称（对齐桌面端国家口径）
COUNTRY_NAME = {'GB': 'United Kingdom', 'ES': 'Spain', 'US': 'United States',
                'DE': 'Germany', 'FR': 'France', 'IT': 'Italy', 'JP': 'Japan'}


# 1) campaign -> [sku] 自动映射（opspulse productad）
ops = psycopg2.connect(host='127.0.0.1', port=15432, dbname='opspulse',
                       user=ENV['OPS_DB_USER'], password=ENV['OPS_DB_PASSWORD'])
oc = ops.cursor()
oc.execute("""SELECT raw->>'campaignId', string_agg(DISTINCT raw->>'sku', '|')
              FROM ops_ads_entities WHERE entity_type='productad' GROUP BY 1""")
camp_sku = {r[0]: [x for x in r[1].split('|') if x] for r in oc.fetchall()}
oc.close(); ops.close()
print('campaign->SKU 映射条数:', len(camp_sku))

# 2) active ads 店
at = psycopg2.connect(host='127.0.0.1', port=15432, dbname='amazontracker',
                      user=ENV['RDS_INTERNAL_USER'], password=ENV['RDS_INTERNAL_PASSWORD'])
at.autocommit = False
cur = at.cursor()
cur.execute("""SELECT a.store_id, a.profile_id, a.lwa_client_id,
                      a.refresh_token_cipher, s.owner_user_id
               FROM sp_amazon_auth a JOIN sp_stores s ON s.id = a.store_id
               WHERE a.kind='ads' AND a.status='active' ORDER BY a.store_id""")
stores = cur.fetchall()
print('active ads 店铺数:', len(stores))


def get_token(client_id, refresh):
    r = sess.post('https://api.amazon.com/auth/o2/token', data={
        'grant_type': 'refresh_token', 'client_id': client_id,
        'client_secret': ENV['OPS_LWA_CLIENT_SECRET'], 'refresh_token': refresh}, timeout=30)
    r.raise_for_status()
    return r.json()['access_token']


def list_invoices(headers, start='20260101'):
    out, cursor = [], None
    end = datetime.datetime.utcnow().strftime('%Y%m%d')
    while True:
        params = {'startDate': start, 'endDate': end}
        if cursor:
            params['cursor'] = cursor
        r = sess.get('https://advertising-api.amazon.com/invoices',
                     headers=headers, params=params, timeout=30)
        r.raise_for_status()
        p = r.json()['payload']
        out.extend(p['invoiceSummaries'])
        cursor = p.get('nextCursor')
        if not cursor:
            break
    return out


grand_total = Decimal('0')
for store_id, profile, client_id, cipher, owner in stores:
    refresh, _ = token_crypto.decrypt(cipher)
    access = get_token(client_id, refresh)
    headers = {'Authorization': 'Bearer ' + access,
               'Amazon-Advertising-API-ClientId': client_id,
               'Amazon-Advertising-API-Scope': str(profile),
               'Accept': 'application/json'}
    summaries = list_invoices(headers)
    print('\n店铺 store=%s profile=%s 发票数=%d' % (store_id, profile, len(summaries)))

    by_month = {}
    for sm in summaries:
        inv_date = sm['invoiceDate']              # YYYYMMDD
        ym = inv_date[:4] + '-' + inv_date[4:6]
        r = sess.get('https://advertising-api.amazon.com/invoices/' + sm['id'],
                     headers=headers, timeout=30)
        r.raise_for_status()
        detail = r.json()['payload']
        by_month.setdefault(ym, []).append((sm, detail))

    for ym, block in sorted(by_month.items()):
        # 发票头 upsert
        for sm, detail in block:
            cur.execute("""INSERT INTO gross_ad_invoices
                (owner_user_id, store_id, invoice_no, invoice_date, year, month,
                 currency, total_amount, campaign_count, fname)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (owner_user_id, store_id, invoice_no) DO UPDATE
                  SET invoice_date=EXCLUDED.invoice_date, year=EXCLUDED.year,
                      month=EXCLUDED.month, currency=EXCLUDED.currency,
                      total_amount=EXCLUDED.total_amount,
                      campaign_count=EXCLUDED.campaign_count""",
                (owner, store_id, sm['id'], sm['invoiceDate'], int(sm['invoiceDate'][:4]), ym,
                 sm['amountDue']['currencyCode'], D(sm['amountDue']['amount']),
                 len(detail.get('invoiceLines', [])), None))

        # 费用按月先删后插
        cur.execute('DELETE FROM gross_ad_costs WHERE store_id=%s AND month=%s',
                    (store_id, ym))
        rows, month_sum = [], Decimal('0')
        reg_by_country = {}
        for sm, detail in block:
            # campaign 级费用行：净 CPC = 发票 cost − 该行监管费（监管费另列，不摊进 SKU）
            for line in detail.get('invoiceLines', []):
                cid = str(line['campaignId'])
                line_reg = sum((D(f['cost']['amount']) for f in line.get('fees', [])
                                if f.get('feeType') == 'REGULATORY_ADVERTISING_FEE'), Decimal('0'))
                net = D(line['cost']['amount']) - line_reg
                skus = camp_sku.get(cid) or [None]
                each = net / len(skus)
                for sku in skus:
                    rows.append((owner, store_id, ym, sku,
                                 line['campaignName'], each))
                    month_sum += each
            # 账号级监管费（按国家汇总，进费用行，不归属 SKU）
            for f in detail.get('invoiceSummary', {}).get('fees', []):
                if f.get('feeType') != 'REGULATORY_ADVERTISING_FEE':
                    continue
                cc = (f.get('feeIdentifiers') or {}).get('countryCode') or 'XX'
                reg_by_country[cc] = reg_by_country.get(cc, Decimal('0')) + D(f['cost']['amount'])
            # 账号级调整（误扣退款等，带正负，不归属 SKU）
            for a in detail.get('adjustments', []):
                amt = D(a['amount']['amount'])
                desc = (a.get('description') or '').strip()[:80]
                rows.append((owner, store_id, ym, None,
                             'Adjustment: ' + desc, amt))
                month_sum += amt
            # 促销 / 赠款（账号级，不归属 SKU）
            for x in detail.get('promotions', []):
                amt = D(x.get('amount', x.get('totalAmount', {})).get('amount', 0))
                name = x.get('description') or x.get('name') or 'promotion'
                rows.append((owner, store_id, ym, None,
                             'Promotion: ' + str(name)[:70], amt))
                month_sum += amt

        # 监管费单独行（Regulatory: 国家名）
        for cc, amt in sorted(reg_by_country.items()):
            rows.append((owner, store_id, ym, None,
                         'Regulatory: ' + COUNTRY_NAME.get(cc, cc), amt))
            month_sum += amt

        cur.executemany("""INSERT INTO gross_ad_costs
            (owner_user_id, store_id, month, sku, campaign, amount)
            VALUES (%s,%s,%s,%s,%s,%s)""", rows)

        inv_total = sum(D(sm['amountDue']['amount']) for sm, _ in block)
        grand_total += inv_total
        flag = 'OK' if abs(month_sum - inv_total) < Decimal('0.02') else 'MISMATCH'
        print('  %s 发票=%d张 发票总额=%.2f 费用行合计=%.2f 行数=%d [%s]'
              % (ym, len(block), inv_total, month_sum, len(rows), flag))

at.commit()
print('\n全部发票金额合计: %.2f USD' % grand_total)
cur.close(); at.close()
