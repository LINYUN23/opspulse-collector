#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""月度汇率 -> gross_fx_rates（owner=1，可扩展多店）
- 数据源：中国货币网 CFETS 人民币汇率中间价历史接口（官方权威）
- 口径：当月各工作日中间价的算术平均 = 官方 Monthly Average Central Parity
  USD 直接取 USD/CNY；JPY 取 100JPY/CNY 月均再除以 100，得到 1 日元兑人民币
- 月份范围：gross_monthly_rows 已出现的全部月份
- ON CONFLICT (owner,currency,month) DO UPDATE，幂等可重跑；当月为截至目前均值，重跑即刷新
"""
import psycopg2, time, calendar
from statistics import mean
from decimal import Decimal, ROUND_HALF_UP
import requests

ENV = {}
for path in ['/etc/rankpulse-api.env', '/opt/opspulse/collector/.env']:
    for line in open(path):
        line = line.strip()
        if line and '=' in line and not line.startswith('#'):
            k, v = line.split('=', 1)
            ENV.setdefault(k.strip(), v.strip().strip("\"").strip("\x27"))

OWNER = 1
API = "https://www.chinamoney.com.cn/ags/ms/cm-u-bk-ccpr/CcprHisNew"
H = {"User-Agent": "Mozilla/5.0",
     "Referer": "https://www.chinamoney.com.cn/chinese/bkccpr/",
     "Accept": "application/json"}
# (gross_fx_rates.currency, CFETS 接口 currency, 换算除数)
CURRENCIES = [("USD", "USD/CNY", 1), ("JPY", "100JPY/CNY", 100)]

# 手动锁定：fx_locks.json 形如 {"USD": ["2026-01", ...], "JPY": []}
# 命中的 (currency, month) 跳过自动覆盖，保留手动写入的固定汇率。
import json, os
LOCK_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fx_locks.json')
def load_locks():
    try:
        with open(LOCK_FILE, encoding='utf-8') as f:
            d = json.load(f)
        return {k: set(v) for k, v in d.items()}
    except (OSError, ValueError):
        return {}
LOCKS = load_locks()


def get_json(params, retries=4):
    for i in range(retries):
        try:
            r = requests.get(API, params=params, headers=H, timeout=20)
            if r.status_code == 200:
                return r.json()
            err = "HTTP %s" % r.status_code
        except requests.RequestException as e:
            err = str(e)
        time.sleep(1.5 * (i + 1))  # 退避后重试（含 WAF 403 / 瞬时网络不可达）
    raise RuntimeError("接口失败 %s: %s" % (params, err))


def month_avg(cfetscur, month):
    y, m = map(int, month.split('-'))
    last = calendar.monthrange(y, m)[1]
    start, end = "%s-%02d-01" % (y, m), "%s-%02d-%02d" % (y, m, last)
    vals, page, total = [], 1, None
    while True:
        j = get_json({"startDate": start, "endDate": end, "currency": cfetscur,
                      "pageNum": page, "pageSize": 15})
        for rec in j.get("records", []):
            vals.append(float(rec["values"][0]))
        total = j["data"]["total"]
        if len(vals) >= total or not j.get("records"):
            break
        page += 1
        time.sleep(0.4)
    if not vals:
        return None, 0
    return mean(vals), len(vals)


at = psycopg2.connect(host='127.0.0.1', port=15432, dbname='amazontracker',
                      user=ENV['RDS_INTERNAL_USER'], password=ENV['RDS_INTERNAL_PASSWORD'])
cur = at.cursor()
cur.execute("SELECT DISTINCT month FROM gross_monthly_rows ORDER BY 1")
months = [r[0] for r in cur.fetchall()]

upsert = """INSERT INTO gross_fx_rates (owner_user_id, currency, month, rate_to_cny, source)
            VALUES (%s,%s,%s,%s,%s)
            ON CONFLICT (owner_user_id, currency, month)
            DO UPDATE SET rate_to_cny=EXCLUDED.rate_to_cny, source=EXCLUDED.source"""

done = 0
for month in months:
    for code, cfetscur, divisor in CURRENCIES:
        if month in LOCKS.get(code, set()):
            print("[locked] %s %s 手动锁定，跳过自动覆盖" % (month, code))
            continue
        avg, n = month_avg(cfetscur, month)
        if avg is None:
            print("[skip] %s %s 无工作日数据" % (month, code))
            continue
        rate = Decimal(str(avg / divisor)).quantize(Decimal('0.000001'), ROUND_HALF_UP)
        cur.execute(upsert, (OWNER, code, month, rate, 'CFETS中间价月均'))
        at.commit()
        done += 1
        print("%s %s: 工作日=%d rate_to_cny=%s" % (month, code, n, rate))
        time.sleep(0.4)

cur.execute("SELECT currency, count(*) FROM gross_fx_rates WHERE owner_user_id=%s GROUP BY 1 ORDER BY 1", (OWNER,))
print("落库汇总:", cur.fetchall())
at.close()
print("完成，共 upsert %d 行" % done)
