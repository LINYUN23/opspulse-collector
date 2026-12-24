#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""一次性：回填 2026-06-09~09-01 的入库配置服务费（ServiceFee）直接 UPSERT ops_finances。"""
import json
import sys
import time
import urllib.parse

import auth
import store_creds


def _tok(t):
    return urllib.parse.quote(t, safe="")

POSTED_AFTER = "2026-06-09T00:00:00Z"
POSTED_BEFORE = "2026-09-01T00:00:00Z"
SOURCE_FILE = "finances/backfill/placement_fee_202606.jsonl"


def load_env_rds():
    env = {}
    with open("/opt/opspulse/collector/.env", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                if k.startswith("RDS_"):
                    env[k] = v.strip().strip('"').strip("'")
    return env


def fetch_service_fees():
    base = "/finances/v0/financialEvents?PostedAfter=%s&PostedBefore=%s&MaxResultsPerPage=100" % (
        POSTED_AFTER, POSTED_BEFORE)
    fees = []
    next_token = None
    while True:
        path = ("/finances/v0/financialEvents?NextToken=%s" % _tok(next_token)) if next_token else base
        st, body = auth.sp_get(path)
        if st != 200:
            raise RuntimeError("HTTP %s: %s" % (st, body[:300]))
        data = json.loads(body)
        fe = data.get("payload", {}).get("FinancialEvents", {})
        fees.extend(fe.get("ServiceFeeEventList", []) or [])
        next_token = data.get("payload", {}).get("NextToken")
        if not next_token:
            break
    return fees


def main():
    auth.set_store_context(1)
    fees = fetch_service_fees()
    print("窗口内 ServiceFee 事件总数:", len(fees))
    placement = [f for f in fees if "Placement" in (f.get("FeeDescription") or "")]
    print("其中入库配置服务费事件:", len(placement))
    for f in placement:
        print("  %s | %s | %s" % (
            f.get("AmazonOrderId"), f.get("FeeDescription"),
            json.dumps(f.get("FeeList"), ensure_ascii=False)))

    env = load_env_rds()
    import psycopg2
    conn = psycopg2.connect(host=env.get("RDS_HOST", "127.0.0.1"),
                            port=int(env.get("RDS_PORT", "15432")),
                            dbname=env["RDS_DB"], user=env["RDS_USER"],
                            password=env["RDS_PASSWORD"], connect_timeout=20)
    cur = conn.cursor()
    sql = """
        INSERT INTO ops_finances (source_file, line_no, data, amazon_order_id, posted_date)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data=EXCLUDED.data,
            amazon_order_id=EXCLUDED.amazon_order_id,
            posted_date=EXCLUDED.posted_date,
            ingested_at=now()
    """
    for i, rec in enumerate(placement, start=1):
        cur.execute(sql, (SOURCE_FILE, i, json.dumps(rec, ensure_ascii=False),
                          rec.get("AmazonOrderId"), rec.get("PostedDate")))
    conn.commit()

    cur.execute("""SELECT amazon_order_id, count(*),
                          round(sum((el->'FeeAmount'->>'CurrencyAmount')::numeric),2)
                   FROM ops_finances,
                        LATERAL jsonb_array_elements(data->'FeeList') el
                   WHERE data->>'FeeDescription'='FBA Inbound Placement Service Fee'
                   GROUP BY amazon_order_id ORDER BY amazon_order_id""")
    print("\n入库后全库入库配置服务费（按货件）:")
    for r in cur.fetchall():
        print("  %-16s %d 笔  %s" % (r[0], r[1], r[2]))
    conn.close()


if __name__ == "__main__":
    main()
