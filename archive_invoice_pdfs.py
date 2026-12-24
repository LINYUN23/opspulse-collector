#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
广告发票 PDF 归档（多店、幂等）
- 遍历 sp_amazon_auth 中 active 的 ads 授权，逐店独立换 token
- 仅归档已结算发票（非 ACCUMULATING）且 downloadableDocuments 含 INVOICE
- 下载走新版 /billing/documents（需全局广告账户 ID + nemo_transactions/billing 权限）
- 命名：/opt/opspulse/invoice-pdfs/store_<id>/<year>/<invoiceDate>-<invoiceNo>.pdf
- 已存在且非空则跳过；权限不足时安全跳过并明确计数，不产生脏数据
"""
import os, sys, json, time
import requests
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
import psycopg2

BASE = 'https://advertising-api.amazon.com'
PDF_ROOT = '/opt/opspulse/invoice-pdfs'
START = '20260101'

sess = requests.Session()
retry = Retry(total=4, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
              allowed_methods=('GET', 'POST'))
sess.mount('https://', HTTPAdapter(max_retries=retry))

at = psycopg2.connect(host='127.0.0.1', port=15432, dbname='amazontracker',
                      user=ENV['RDS_INTERNAL_USER'], password=ENV['RDS_INTERNAL_PASSWORD'])
cur = at.cursor()
cur.execute("""SELECT a.store_id, a.profile_id, a.lwa_client_id, a.refresh_token_cipher
               FROM sp_amazon_auth a WHERE a.kind='ads' AND a.status='active'
               ORDER BY a.store_id""")
stores = cur.fetchall()


def get_token(client_id, refresh):
    r = sess.post('https://api.amazon.com/auth/o2/token', data={
        'grant_type': 'refresh_token', 'client_id': client_id,
        'client_secret': ENV['OPS_LWA_CLIENT_SECRET'], 'refresh_token': refresh}, timeout=30)
    r.raise_for_status()
    return r.json()['access_token']


def list_invoices(headers):
    out, cursor = [], None
    end = time.strftime('%Y%m%d')
    while True:
        params = {'startDate': START, 'endDate': end}
        if cursor:
            params['cursor'] = cursor
        p = sess.get(BASE + '/invoices', headers=headers, params=params, timeout=30).json()['payload']
        out.extend(p['invoiceSummaries'])
        cursor = p.get('nextCursor')
        if not cursor:
            break
    return out


def resolve_global_id(headers, profile_id):
    """返回 (gid, error)。新版 /adsAccounts 在旧集成上可能 403/路由不可用。"""
    r = sess.get(BASE + '/adsAccounts', headers=headers, timeout=30)
    if r.status_code != 200:
        return None, 'adsAccounts HTTP %s: %s' % (r.status_code, r.text[:160])
    for a in r.json().get('adsAccounts', []):
        pids = [x.get('profileId') for x in a.get('alternateIds', [])]
        if profile_id in pids:
            return a['adsAccountId'], None
    return None, '未找到含 profile %s 的全局广告账户' % profile_id


for store_id, profile, client_id, cipher in stores:
    refresh, _ = token_crypto.decrypt(cipher)
    access = get_token(client_id, refresh)
    headers = {'Authorization': 'Bearer ' + access,
               'Amazon-Advertising-API-ClientId': client_id,
               'Amazon-Advertising-API-Scope': str(profile),
               'Accept': 'application/json'}
    invoices = list_invoices(headers)
    ready = [x for x in invoices if x.get('downloadableDocuments') and x['status'] != 'ACCUMULATING']
    print('\n店铺 store=%s profile=%s 发票总数=%d 可归档=%d' % (store_id, profile, len(invoices), len(ready)))

    gid, gid_err = resolve_global_id(headers, profile)
    if not gid:
        print('  [权限不足] 无法获取全局广告账户ID，本店铺跳过 PDF 下载：%s' % gid_err)
        print('  需在 Ads Partner/重新授权获得 billing 权限后重跑。')
        continue

    store_dir = os.path.join(PDF_ROOT, 'store_%s' % store_id)
    ok = skip = fail = 0
    for sm in ready:
        inv_id = sm['id']
        inv_date = sm['invoiceDate']
        year = inv_date[:4]
        ddir = os.path.join(store_dir, year)
        os.makedirs(ddir, exist_ok=True)
        dest = os.path.join(ddir, '%s-%s.pdf' % (inv_date, inv_id))
        if os.path.exists(dest) and os.path.getsize(dest) > 0:
            skip += 1
            continue
        try:
            h = dict(headers)
            h['Amazon-Ads-AccountId'] = gid
            h.pop('Amazon-Advertising-API-Scope', None)
            r = sess.get(BASE + '/billing/documents/%s' % inv_id,
                         headers=h, params={'docType': 'INVOICE'}, timeout=60)
            if r.status_code != 200:
                raise RuntimeError('GetDocument HTTP %s: %s' % (r.status_code, r.text[:200]))
            docs = r.json().get('availableDocuments', [])
            pick = next((d for d in docs if d.get('docType') == 'INVOICE'), docs[0] if docs else None)
            if not pick:
                raise RuntimeError('availableDocuments 为空: %s' % json.dumps(r.json())[:200])
            storage = pick.get('storagePath')
            print('  调试 %s storagePath=%s' % (inv_id, storage))
            url = storage if str(storage).startswith('http') else BASE + '/' + str(storage).lstrip('/')
            fr = sess.get(url, headers=h, timeout=120)
            if fr.status_code != 200 or not fr.content.startswith(b'%PDF'):
                raise RuntimeError('文件下载 HTTP %s 头=%r' % (fr.status_code, fr.content[:8]))
            tmp = dest + '.part'
            with open(tmp, 'wb') as f:
                f.write(fr.content)
            os.rename(tmp, dest)
            ok += 1
        except Exception as e:
            fail += 1
            print('  [失败] %s: %s' % (inv_id, e))
    print('  归档完成：新下载=%d 跳过(已存在)=%d 失败=%d 目录=%s' % (ok, skip, fail, store_dir))

at.close()
print('\n发票 PDF 归档任务结束')
