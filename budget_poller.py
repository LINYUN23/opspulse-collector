#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""分钟级预算消耗轮询器（替代卡住的 SNS budget-usage 推送确认）。

数据源：POST /sp/campaigns/budget/usage（SP 近实时预算消耗百分比）
  - 批量（每批 <=100 campaign），返回 budget / budgetUsagePercent / usageUpdatedTimestamp
  - estimated_spend = budget × percent / 100，反推当日累计花费
落库：opspulse.ops_ads_budget_events（按 scope+product+评估时间去重 upsert）
由 systemd timer 每 5 分钟触发一次；脚本单次执行后退出，异常不吞、超时受控。
"""
import json
import os
import sys
import time
import datetime

import psycopg2
import psycopg2.extras
import requests

ENV_PATH = "/opt/opspulse/collector/.env"
PROFILE_ID = "3761562131133727"
BATCH = 100
API_CT = "application/vnd.spcampaignbudgetusage.v1+json"
BASE = "https://advertising-api.amazon.com"


def log(msg):
    print("%s %s" % (datetime.datetime.now(datetime.timezone.utc)
          .strftime("%Y-%m-%dT%H:%M:%SZ"), msg), flush=True)


def load_env():
    env = {}
    for line in open(ENV_PATH):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip("\"'")
    return env


def get_token(env):
    r = requests.post("https://api.amazon.com/auth/o2/token", data={
        "grant_type": "refresh_token",
        "refresh_token": env["OPS_LWA_REFRESH_TOKEN"],
        "client_id": env["OPS_LWA_CLIENT_ID"],
        "client_secret": env["OPS_LWA_CLIENT_SECRET"]}, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]


UPSERT = """
INSERT INTO ops_ads_budget_events
  (profile_id, advertiser_id, marketplace_id, usage_updated_at, budget_scope_id,
   budget_scope_type, advertising_product_type, budget, budget_usage_percentage,
   estimated_spend, raw)
VALUES %s
ON CONFLICT (budget_scope_id, advertising_product_type, usage_updated_at) DO UPDATE SET
  profile_id = EXCLUDED.profile_id,
  advertiser_id = EXCLUDED.advertiser_id,
  marketplace_id = EXCLUDED.marketplace_id,
  budget = EXCLUDED.budget,
  budget_usage_percentage = EXCLUDED.budget_usage_percentage,
  estimated_spend = EXCLUDED.estimated_spend,
  raw = EXCLUDED.raw,
  received_at = now()
"""


def connect_with_retry(env, attempts=3, wait_sec=5):
    # 跨境多跳隧道偶发超时：有限重试，避免一次抖动即判失败
    last_err = None
    for i in range(1, attempts + 1):
        try:
            return psycopg2.connect(
                host=env["RDS_HOST"], port=env["RDS_PORT"], dbname=env["RDS_DB"],
                user=env["RDS_USER"], password=env["RDS_PASSWORD"],
                connect_timeout=20, keepalives=1, keepalives_idle=60,
                keepalives_interval=30, keepalives_count=3)
        except Exception as e:
            last_err = e
            if i < attempts:
                log("连接失败(第%d/%d次) %s，%ds后重试" % (i, attempts, e, wait_sec))
                time.sleep(wait_sec)
    raise last_err


def _retry_wait(resp, attempt):
    # 优先尊重 Amazon 的 Retry-After（秒），否则指数退避，封顶 30s
    ra = resp.headers.get("Retry-After")
    if ra:
        try:
            return max(1.0, min(float(ra), 60.0))
        except ValueError:
            pass
    return min(2.0 ** attempt, 30.0)


def post_with_retry(url, headers, payload, attempts=4):
    # 429 限流 / 5xx 服务端错误：退避重试，避免一次瞬时限流即判失败。
    # 轮询类任务对延迟不敏感，重试 4 次仍失败才抛错（保留 P1 告警语义）。
    last = None
    for k in range(1, attempts + 1):
        resp = requests.post(url, headers=headers, json=payload, timeout=40)
        if resp.status_code == 429 or resp.status_code >= 500:
            last = resp
            if k < attempts:
                wait = _retry_wait(resp, k)
                log("接口返回 %d，%.0fs 后重试(%d/%d)"
                    % (resp.status_code, wait, k, attempts))
                time.sleep(wait)
                continue
        resp.raise_for_status()
        return resp
    last.raise_for_status()


def main():
    env = load_env()
    conn = connect_with_retry(env)
    conn.autocommit = True
    cur = conn.cursor()

    # 全部 present campaign 及其 advertiser。
    # 权威来源是实时实体表（5 分钟刷新），覆盖无 Stream 事件的活动（含新建 SKAG），
    # 口径与 campaign-entity 对齐。实体表无 advertiser_id 列；当前单广告账户
    # advertiser 全表唯一，从 hourly 表取该账户标量值统一回填，不依赖单个活动是否有 Stream 事件。
    cur.execute("""SELECT campaign_id,
                          (SELECT MAX(advertiser_id) FROM ops_ads_stream_hourly)
                   FROM ops_ads_entity_current
                   WHERE entity_type='campaign' AND ad_channel='SP' AND present=true
                   ORDER BY campaign_id""")
    camp_adv = cur.fetchall()
    if not camp_adv:
        log("无 campaign，退出"); return
    adv_of = {c: a for c, a in camp_adv}
    cids = [c for c, _ in camp_adv]
    log("campaign 数=%d" % len(cids))

    tok = get_token(env)
    headers = {
        "Authorization": "Bearer " + tok,
        "Amazon-Advertising-API-ClientId": env["OPS_LWA_CLIENT_ID"],
        "Amazon-Advertising-API-Scope": PROFILE_ID,
        "Content-Type": API_CT, "Accept": API_CT}

    rows = []
    n_err = 0
    for i in range(0, len(cids), BATCH):
        chunk = cids[i:i + BATCH]
        r = post_with_retry(BASE + "/sp/campaigns/budget/usage",
                            headers=headers, payload={"campaignIds": chunk})
        d = r.json()
        n_err += len(d.get("error") or [])
        for s in d.get("success") or []:
            cid = str(s["campaignId"])
            try:
                budget = float(s["budget"])
                pct = float(s["budgetUsagePercent"])
            except (KeyError, TypeError, ValueError):
                continue
            est = round(budget * pct / 100.0, 4)
            rows.append((
                PROFILE_ID,
                adv_of.get(cid),
                None,
                s.get("usageUpdatedTimestamp"),
                cid,
                "CAMPAIGN",
                "sp",
                budget,
                round(pct, 4),
                est,
                json.dumps(s, ensure_ascii=False),
            ))

    if rows:
        psycopg2.extras.execute_values(cur, UPSERT, rows, page_size=200)
    nonzero = sum(1 for x in rows if x[8] > 0)
    log("写入=%d 非零=%d 接口错误=%d" % (len(rows), nonzero, n_err))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log("FATAL %s: %s" % (type(e).__name__, e))
        sys.exit(1)
