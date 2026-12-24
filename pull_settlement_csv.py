#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
拉取指定月份的「日期范围交易报表」(GET_DATE_RANGE_FINANCIAL_TRANSACTION_DATA)
- 应用无权 createReport，但可读取后台已生成、DONE 的报表并下载
- 落盘 /opt/opspulse/data/settlement/<YYYY-MM>.csv，供 Node gross-import 入库
用法：python3 pull_settlement_csv.py 2026-10 [--out 路径]
"""
import sys, os, json, gzip, urllib.request, urllib.parse
from datetime import datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import auth

RT = 'GET_DATE_RANGE_FINANCIAL_TRANSACTION_DATA'
DEFAULT_OUT_DIR = '/opt/opspulse/data/settlement'


def month_of(iso):
    # 2026-10-01T07:00:00+00:00 -> 2026-10
    return iso[:7]


def main():
    if len(sys.argv) < 2:
        print('用法: pull_settlement_csv.py YYYY-MM [--out 路径]', file=sys.stderr)
        return 2
    month = sys.argv[1]
    if not (len(month) == 7 and month[4] == '-'):
        print('月份格式应为 YYYY-MM', file=sys.stderr)
        return 2
    out = None
    if '--out' in sys.argv:
        out = sys.argv[sys.argv.index('--out') + 1]
    out = out or os.path.join(DEFAULT_OUT_DIR, month + '.csv')

    q = urllib.parse.quote(RT, safe='')
    path = '/reports/2021-06-30/reports?reportTypes=%s&pageSize=100' % q
    st, body = auth.sp_get(path)
    if st != 200:
        print('报表列表 HTTP %s: %s' % (st, body[:200]), file=sys.stderr)
        return 1
    reps = json.loads(body).get('reports', [])
    cand = [r for r in reps
            if r.get('processingStatus') == 'DONE'
            and r.get('dataStartTime') and month_of(r['dataStartTime']) == month]
    if not cand:
        print('未找到 %s 的 DONE 交易报表（请先在卖家后台「付款-报告库」生成该月交易报告）' % month,
              file=sys.stderr)
        return 3
    def _span_days(r):
        try:
            s0 = datetime.fromisoformat(r['dataStartTime'].replace('Z', '+00:00'))
            s1 = datetime.fromisoformat(r['dataEndTime'].replace('Z', '+00:00'))
            return (s1 - s0).total_seconds() / 86400.0
        except Exception:
            return None

    # 优先选单月窗口（25~35 天），避免误选跨多月的大报表；无单月报表才回退全部候选
    single = [r for r in cand
              if r.get('dataEndTime') and _span_days(r) is not None
              and 25 <= _span_days(r) <= 35]
    target = sorted(single or cand, key=lambda r: r['reportId'])[-1]
    rid = target['reportId']

    st, body = auth.sp_get('/reports/2021-06-30/reports/%s' % rid)
    doc_id = json.loads(body)['reportDocumentId']
    st, body = auth.sp_get('/reports/2021-06-30/documents/%s' % doc_id)
    doc = json.loads(body)
    raw = urllib.request.urlopen(urllib.request.Request(doc['url']), timeout=90).read()
    if doc.get('compressionAlgorithm') == 'GZIP' or raw[:2] == b'\x1f\x8b':
        raw = gzip.decompress(raw)

    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, 'wb') as f:
        f.write(raw)
    print(out)
    return 0


if __name__ == '__main__':
    sys.exit(main())
