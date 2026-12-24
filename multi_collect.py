#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
多店广告采集编排器（M1）。

枚举「启用中且有 active ads 授权」的店铺，逐店注入上下文后调 collectors_ads.collect，
写 sp_data_freshness，单店失败隔离。不替代现有 cron，先手动 / 灰度运行，验证一致后再切调度。

用法：
  python3 multi_collect.py [--store ID] [--mode auto|backfill] [--start YYYY-MM-DD] [--end YYYY-MM-DD]
"""
import argparse
import datetime
import json
import os
import sys
import time

COLLECTOR_DIR = "/opt/opspulse/collector"
MAX_BACKFILL_DAYS = 31
sys.path.insert(0, COLLECTOR_DIR)


def load_kv(path):
    """把 KEY=value 文件并入环境变量（不覆盖已有值）。"""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            if k and k not in os.environ:
                os.environ[k] = v.strip().strip('"').strip("'")


# 系统 env（ADS_CLIENT_SECRET 等）+ 采集器 .env（AT_* 连接信息）
load_kv("/etc/rankpulse-api.env")
load_kv(os.path.join(COLLECTOR_DIR, ".env"))

import psycopg2  # noqa: E402
import store_creds  # noqa: E402
import collectors_ads  # noqa: E402


def connect_personal():
    return psycopg2.connect(
        host=os.environ.get("RDS_HOST", "127.0.0.1"),
        port=int(os.environ.get("RDS_PORT", "15432")),
        dbname=os.environ.get("AT_DB", "amazontracker"),
        user=os.environ.get("AT_USER", "app_writer"),
        password=os.environ.get("AT_PASSWORD"),
    )


def list_targets(store_id):
    """返回启用中、有 active ads 授权的店铺及其 profile 集合。"""
    conn = connect_personal()
    try:
        cur = conn.cursor()
        where = "AND s.id = %s" % int(store_id) if store_id else ""
        cur.execute(
            """SELECT s.id, s.owner_user_id, s.marketplace, s.currency, s.ov,
                      array_agg(m.profile_id ORDER BY m.profile_id) AS profile_ids
               FROM sp_stores s
               JOIN sp_api_profile_map m ON m.store_id = s.id AND m.enabled
               WHERE EXISTS (SELECT 1 FROM sp_amazon_auth a
                             WHERE a.store_id = s.id AND a.kind = 'ads'
                               AND a.status = 'active')
                     %s
               GROUP BY s.id, s.owner_user_id, s.marketplace, s.currency, s.ov
               ORDER BY s.id""" % where)
        return cur.fetchall()
    finally:
        conn.close()


def write_freshness(store_id, date_strs):
    """每店每日期写 ads 水位，UPSERT 刷新 ready_at。"""
    conn = connect_personal()
    try:
        cur = conn.cursor()
        for d in date_strs:
            cur.execute(
                """INSERT INTO sp_data_freshness(store_id, data_date, kind, ready_at)
                   VALUES (%s, %s, 'ads', now())
                   ON CONFLICT (store_id, data_date, kind)
                   DO UPDATE SET ready_at = now()""",
                (store_id, d))
        conn.commit()
    finally:
        conn.close()


def build_context(store):
    """从店铺与 sp_amazon_auth 构造注入上下文。"""
    sid, owner, marketplace, currency, ov, profile_ids = store
    region = "JP" if marketplace == "JP" else "US"
    ep = collectors_ads.REGION_ENDPOINTS[region]

    cred = store_creds.get_store_credential(sid, "ads")
    if not cred or cred.get("status") != "active" or not cred.get("refresh_token"):
        raise RuntimeError("店铺 %s 无有效 ads 凭证" % sid)

    client_id = cred["client_id"]
    secret = os.environ.get("ADS_CLIENT_SECRET")
    env_ads_client = os.environ.get("ADS_CLIENT_ID")
    if env_ads_client and client_id != env_ads_client:
        print("[WARN] 店铺 %s client_id 与环境 ADS_CLIENT_ID 不一致，仍用 ADS_CLIENT_SECRET" % sid)

    return {
        "store_id": sid,
        "region": region,
        "base": ep["base"],
        "token_url": ep["token_url"],
        "client_id": client_id,
        "client_secret": secret,
        "refresh_token": cred["refresh_token"],
        "profile_ids": [int(x) for x in profile_ids],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--store", type=int)
    ap.add_argument("--mode", default="auto", choices=["auto", "backfill"])
    ap.add_argument("--start")
    ap.add_argument("--end")
    args = ap.parse_args()

    if args.mode == "backfill" and not (args.start and args.end):
        print("[ERROR] backfill 必须带 --start 和 --end")
        return 2

    if args.mode == "backfill":
        d0 = datetime.date.fromisoformat(args.start)
        d1 = datetime.date.fromisoformat(args.end)
        if (d1 - d0).days + 1 > MAX_BACKFILL_DAYS:
            print("[ERROR] 单批 backfill 最多 %d 天，请分小批次跑（官方建议避免大批量报表请求）"
                  % MAX_BACKFILL_DAYS)
            return 2

    targets = list_targets(args.store)
    print("[INFO] 目标店铺数=%d mode=%s" % (len(targets), args.mode))

    results = []
    for store in targets:
        sid = store[0]
        t0 = time.time()
        try:
            ctx = build_context(store)
            collectors_ads.set_context(ctx)
            res = collectors_ads.collect(args.mode, args.start, args.end)
            if res.get("dates"):
                write_freshness(sid, res["dates"])
            results.append({"store_id": sid, "ok": True,
                            "elapsed": round(time.time() - t0, 1), "result": res})
            print("[OK] store=%s elapsed=%ss" % (sid, round(time.time() - t0, 1)))
        except (collectors_ads.TokenInvalid, collectors_ads.ConsentRequired) as e:
            store_creds.mark_status(sid, "ads", "expired", str(e)[:300])
            results.append({"store_id": sid, "ok": False, "expired": True,
                            "error": str(e)[:200]})
            print("[EXPIRED] store=%s %s" % (sid, e))
        except Exception as e:
            results.append({"store_id": sid, "ok": False, "error": str(e)[:200]})
            print("[FAIL] store=%s %s" % (sid, e))
        finally:
            collectors_ads.clear_context()

    print("RESULT_JSON=" + json.dumps(results, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
