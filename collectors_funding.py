#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
平台资金管理 · 采集器（SP-API 只读，仅香港 ECS 公网 IP 发起）
逐店采集：
  1) Finances 2024-06-19 listBalances   -> ops_fund_balances（递归扁平化，upsert 最新）
  2) Transfers 2024-06-01 listPayouts   -> ops_payouts（历史转出，upsert 保留）
  3) Transfers 2024-06-01 listExpectedPayouts -> ops_payouts（预计排期，先删后插）
并维护 ops_fund_sync_state。单店失败不影响其他店。
定时：cron 每 3 小时；日志 /opt/opspulse/logs/collect-funding.log
"""
import os
import sys
import json
import datetime
import traceback
import urllib.parse

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import auth          # noqa: E402
import store_creds   # noqa: E402

ENV_PATH = "/opt/opspulse/collector/.env"
for line in open(ENV_PATH, encoding="utf-8"):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k, v.strip().strip('"').strip("'"))

PAYOUTS_PATH = "/finances/transfers/2024-06-01/payouts"
EXPECTED_PATH = "/finances/transfers/2024-06-01/payouts/expected"
BALANCES_PATH = "/finances/2024-06-19/balances"


def log(msg):
    print("[%s] %s" % (datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def db_connect():
    return psycopg2.connect(
        host=os.environ["RDS_HOST"], port=int(os.environ["RDS_PORT"]),
        dbname="opspulse", user=os.environ["RDS_USER"],
        password=os.environ["RDS_PASSWORD"])


# ---------- 分页拉取（兼容 payload 包裹与裸对象两种响应） ----------
def _extract(body, list_key):
    data = json.loads(body)
    if isinstance(data, dict) and "payload" in data and isinstance(data["payload"], dict):
        data = data["payload"]
    items = data.get(list_key) or []
    return items, data.get("nextToken")


def paged_get(path, list_key, extra_query=""):
    items, next_token = _extract_list(path, None, extra_query)
    while next_token:
        more, next_token = _extract_list(path, next_token, extra_query)
        items.extend(more)
    return items


def _extract_list(path, next_token, extra_query=""):
    if next_token:
        url = path + "?" + (extra_query + "&" if extra_query else "") \
            + "nextToken=" + urllib.parse.quote(next_token, safe="")
    elif extra_query:
        url = path + "?" + extra_query
    else:
        url = path
    st, body = auth.sp_get(url)
    if st != 200:
        raise RuntimeError("HTTP %s: %s" % (st, body[:300]))
    return _extract(body, _list_key_of(path))


def _list_key_of(path):
    if path == EXPECTED_PATH:
        return "expectedPayouts"
    return "payouts"


# ---------- 1) 余额递归扁平化 ----------
def flatten_balances(store_id, top_nodes):
    rows = []
    for top in top_nodes:
        meta = top.get("partnerMetadata") or {}
        last_updated = top.get("lastUpdatedTime")
        as_of = top.get("asOfDate")

        def walk(node):
            amt = node.get("amount") or {}
            rows.append((
                store_id,
                meta.get("partnerId"),
                meta.get("accountType"),
                meta.get("marketplaceId"),
                node.get("balanceType"),
                amt.get("currencyCode"),
                amt.get("currencyAmount"),
                last_updated,
                as_of,
            ))
            for child in node.get("balances") or []:
                walk(child)

        walk(top)
    return rows


UPSERT_BALANCE_SQL = """
    INSERT INTO ops_fund_balances
        (store_id, seller_id, account_type, marketplace_id, balance_type,
         currency_code, amount, last_updated_time, as_of_date, ingested_at)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,now())
    ON CONFLICT (store_id, account_type, marketplace_id, balance_type, currency_code)
    DO UPDATE SET
        seller_id=EXCLUDED.seller_id, amount=EXCLUDED.amount,
        last_updated_time=EXCLUDED.last_updated_time,
        as_of_date=EXCLUDED.as_of_date, ingested_at=now()
"""


# ---------- 2) 历史转出 ----------
def _paid_date(history):
    for entry in history or []:
        if entry.get("status") == "PAID":
            return entry.get("lastUpdatedDate")
    return None


def _failure_reason(history):
    for entry in history or []:
        if entry.get("failureReason"):
            return entry["failureReason"]
    return None


def flatten_payouts(store_id, payouts):
    rows = []
    for p in payouts:
        amount = p.get("amount") or {}
        period = p.get("period") or {}
        rows.append((
            store_id, p.get("id"), False, p.get("type"), p.get("currentStatus"),
            amount.get("value"), amount.get("unit"),
            p.get("creationDate"), None, _paid_date(p.get("statusHistory")),
            period.get("startDate"), period.get("endDate"),
            p.get("accountTail"), p.get("paymentMethod"), p.get("paymentRail"),
            p.get("traceId"), _failure_reason(p.get("statusHistory")),
            json.dumps(p.get("statusHistory"), ensure_ascii=False),
            json.dumps(p.get("relatedIdentifiers"), ensure_ascii=False),
            json.dumps(p, ensure_ascii=False),
        ))
    return rows


# ---------- 3) 预计转出（合成稳定键） ----------
def flatten_expected(store_id, expected):
    rows = []
    for e in expected:
        meta = e.get("partnerMetadata") or {}
        amount = e.get("amount") or {}
        period = e.get("period") or {}
        scheduled = e.get("scheduledDate")
        sched_day = (scheduled or "")[:10]
        synth_id = "EXP|%s|%s|%s" % (
            meta.get("marketplaceId"), meta.get("accountType"), sched_day)
        rows.append((
            store_id, synth_id, True, None, e.get("status"),
            amount.get("value"), amount.get("unit"),
            None, scheduled, None,
            period.get("startDate"), period.get("endDate"),
            e.get("accountTail"), e.get("paymentMethod"), None, None, None,
            None,
            json.dumps(e.get("relatedIdentifiers"), ensure_ascii=False),
            json.dumps(e, ensure_ascii=False),
        ))
    return rows


UPSERT_PAYOUT_SQL = """
    INSERT INTO ops_payouts
        (store_id, payout_id, is_expected, payout_type, status, amount, currency_code,
         creation_date, scheduled_date, paid_date, period_start, period_end,
         account_tail, payment_method, payment_rail, trace_id, failure_reason,
         status_history, related_identifiers, data, ingested_at)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now())
    ON CONFLICT (store_id, payout_id) DO UPDATE SET
        is_expected=EXCLUDED.is_expected, payout_type=EXCLUDED.payout_type,
        status=EXCLUDED.status, amount=EXCLUDED.amount,
        currency_code=EXCLUDED.currency_code, creation_date=EXCLUDED.creation_date,
        scheduled_date=EXCLUDED.scheduled_date, paid_date=EXCLUDED.paid_date,
        period_start=EXCLUDED.period_start, period_end=EXCLUDED.period_end,
        account_tail=EXCLUDED.account_tail, payment_method=EXCLUDED.payment_method,
        payment_rail=EXCLUDED.payment_rail, trace_id=EXCLUDED.trace_id,
        failure_reason=EXCLUDED.failure_reason,
        status_history=EXCLUDED.status_history,
        related_identifiers=EXCLUDED.related_identifiers,
        data=EXCLUDED.data, ingested_at=now()
"""


def process_store(conn, store_id):
    auth.set_store_context(store_id)
    cur = conn.cursor()

    # 1) 余额
    st, body = auth.sp_get(BALANCES_PATH)
    if st != 200:
        raise RuntimeError("Balances HTTP %s: %s" % (st, body[:300]))
    top_nodes = (json.loads(body).get("payload") or {}).get("balances") or []
    bal_rows = flatten_balances(store_id, top_nodes)
    cur.executemany(UPSERT_BALANCE_SQL, bal_rows)
    last_data_time = None
    seller_id = None
    for top in top_nodes:
        if top.get("lastUpdatedTime"):
            last_data_time = top["lastUpdatedTime"]
        m = top.get("partnerMetadata") or {}
        if m.get("partnerId"):
            seller_id = m["partnerId"]
    log("店铺 %s：余额 %d 行" % (store_id, len(bal_rows)))

    # 2) 历史转出（listPayouts 强制要求 createdAfter；取最近 180 天）
    after = (datetime.datetime.now(datetime.timezone.utc)
             - datetime.timedelta(days=180)).strftime("%Y-%m-%dT%H:%M:%SZ")
    payouts = paged_get(PAYOUTS_PATH, "payouts",
                        "createdAfter=" + urllib.parse.quote(after, safe=""))
    pay_rows = flatten_payouts(store_id, payouts)
    cur.executemany(UPSERT_PAYOUT_SQL, pay_rows)
    log("店铺 %s：历史转出 %d 笔" % (store_id, len(pay_rows)))

    # 3) 预计转出（先删后插，保证排期与亚马逊一致）
    cur.execute("DELETE FROM ops_payouts WHERE store_id=%s AND is_expected=true", (store_id,))
    expected = paged_get(EXPECTED_PATH, "expectedPayouts")
    exp_rows = flatten_expected(store_id, expected)
    cur.executemany(UPSERT_PAYOUT_SQL, exp_rows)
    log("店铺 %s：预计转出 %d 笔" % (store_id, len(exp_rows)))

    # 4) 同步状态
    cur.execute("""
        INSERT INTO ops_fund_sync_state
            (store_id, seller_id, last_success_at, last_data_time, last_error,
             run_count, updated_at)
        VALUES (%s,%s,now(),%s,NULL,1,now())
        ON CONFLICT (store_id) DO UPDATE SET
            seller_id=EXCLUDED.seller_id,
            last_success_at=now(), last_data_time=EXCLUDED.last_data_time,
            last_error=NULL, run_count=ops_fund_sync_state.run_count+1,
            updated_at=now()
    """, (store_id, seller_id, last_data_time))
    conn.commit()


def main():
    stores = store_creds.list_active_stores("spapi")
    log("开始采集，active 店铺 %d 家：%s" % (len(stores), stores))
    if not stores:
        log("无 active 店铺，结束")
        return
    conn = db_connect()
    ok, fail = 0, 0
    for store_id in stores:
        try:
            process_store(conn, store_id)
            ok += 1
        except Exception as e:
            fail += 1
            conn.rollback()
            log("店铺 %s 采集失败：%s" % (store_id, e))
            traceback.print_exc()
            try:
                cur = conn.cursor()
                cur.execute("""
                    INSERT INTO ops_fund_sync_state (store_id, last_success_at, last_error,
                        run_count, updated_at)
                    VALUES (%s, NULL, %s, 0, now())
                    ON CONFLICT (store_id) DO UPDATE SET
                        last_error=EXCLUDED.last_error, updated_at=now()
                """, (store_id, str(e)[:500]))
                conn.commit()
            except Exception:
                conn.rollback()
    conn.close()
    log("采集结束：成功 %d，失败 %d" % (ok, fail))
    if fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
