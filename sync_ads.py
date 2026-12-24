#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 广告数据本地 JSONL -> 火山 RDS 同步器（契约 §1.2，3 张表）
模式照抄 sync_rds.py：
- fcntl flock 防并发；iter_files(since_hours=48) 增量；per-file try/except + rollback
- ops_ads_daily / ops_ads_keywords 以 (source_file, line_no) 为幂等主键 ON CONFLICT DO UPDATE
- ops_ads_profiles 以 profile_id 为主键（快照 UPSERT）
- 业务键跨文件去重；建表后 GRANT SELECT TO app_reader
凭证只从 /opt/opspulse/collector/.env 读取，不落任何别处。
"""
import os
import sys
import json
import fcntl
import time
import traceback
import socket

# 防并发：独立锁文件，避免与主 sync_rds.py 撞车
_LOCK_FILE = open("/tmp/opspulse_sync_ads.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 sync_ads 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

API_DIRS = ["ads_profiles", "ads_daily", "ads_keywords", "ads_sku_daily",
            "ads_purchased_daily", "ads_placement_daily"]

TABLE_DDL = {
    "ads_profiles": """
        CREATE TABLE IF NOT EXISTS ops_ads_profiles (
            source_file  TEXT NOT NULL,
            line_no      INT  NOT NULL,
            data         JSONB NOT NULL,
            profile_id   BIGINT PRIMARY KEY,
            country_code TEXT,
            currency_code TEXT,
            timezone     TEXT,
            account_info JSONB,
            fetched_at   TIMESTAMPTZ,
            ingested_at  TIMESTAMPTZ DEFAULT now()
        );
    """,
    "ads_daily": """
        CREATE TABLE IF NOT EXISTS ops_ads_daily (
            source_file    TEXT NOT NULL,
            line_no        INT  NOT NULL,
            data           JSONB NOT NULL,
            report_date    TEXT,
            profile_id     BIGINT,
            ad_channel     TEXT NOT NULL DEFAULT 'SP',
            campaign_id    TEXT,
            campaign_name  TEXT,
            campaign_state TEXT,
            targeting_type TEXT,
            impressions    INT,
            clicks         INT,
            spend          NUMERIC,
            orders         INT,
            sales          NUMERIC,
            acos           NUMERIC,
            ctr            NUMERIC,
            cpc            NUMERIC,
            ingested_at    TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        ALTER TABLE ops_ads_daily ADD COLUMN IF NOT EXISTS ad_channel TEXT NOT NULL DEFAULT 'SP';
        CREATE INDEX IF NOT EXISTS idx_ops_ads_daily_date ON ops_ads_daily(report_date);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_daily_profile ON ops_ads_daily(profile_id);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_daily_campaign ON ops_ads_daily(campaign_id);
    """,
    "ads_keywords": """
        CREATE TABLE IF NOT EXISTS ops_ads_keywords (
            source_file    TEXT NOT NULL,
            line_no        INT  NOT NULL,
            data           JSONB NOT NULL,
            report_date    TEXT,
            profile_id     BIGINT,
            ad_channel     TEXT NOT NULL DEFAULT 'SP',
            campaign_id    TEXT,
            campaign_name  TEXT,
            ad_group_id    TEXT,
            ad_group_name  TEXT,
            keyword        TEXT,
            match_type     TEXT,
            impressions    INT,
            clicks         INT,
            spend          NUMERIC,
            orders         INT,
            sales          NUMERIC,
            acos           NUMERIC,
            ctr            NUMERIC,
            cpc            NUMERIC,
            ingested_at    TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        ALTER TABLE ops_ads_keywords ADD COLUMN IF NOT EXISTS ad_channel TEXT NOT NULL DEFAULT 'SP';
        CREATE INDEX IF NOT EXISTS idx_ops_ads_kw_date ON ops_ads_keywords(report_date);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_kw_profile ON ops_ads_keywords(profile_id);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_kw_campaign ON ops_ads_keywords(campaign_id);
    """,
    "ads_sku_daily": """
        CREATE TABLE IF NOT EXISTS ops_ads_sku_daily (
            source_file    TEXT NOT NULL,
            line_no        INT  NOT NULL,
            data           JSONB NOT NULL,
            report_date    TEXT,
            profile_id     BIGINT,
            ad_channel     TEXT NOT NULL DEFAULT 'SP',
            sku            TEXT,
            asin           TEXT,
            campaign_id    TEXT,
            campaign_name  TEXT,
            impressions    INT,
            clicks         INT,
            spend          NUMERIC,
            orders         INT,
            sales          NUMERIC,
            acos           NUMERIC,
            ctr            NUMERIC,
            cpc            NUMERIC,
            ingested_at    TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        ALTER TABLE ops_ads_sku_daily ADD COLUMN IF NOT EXISTS ad_channel TEXT NOT NULL DEFAULT 'SP';
        CREATE INDEX IF NOT EXISTS idx_ops_ads_sku_date ON ops_ads_sku_daily(report_date);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_sku_sku ON ops_ads_sku_daily(sku);
    """,
    "ads_purchased_daily": """
        CREATE TABLE IF NOT EXISTS ops_ads_purchased_daily (
            source_file     TEXT NOT NULL,
            line_no         INT  NOT NULL,
            data            JSONB NOT NULL,
            report_date     TEXT,
            profile_id      BIGINT,
            ad_channel      TEXT NOT NULL DEFAULT 'SP',
            campaign_id     TEXT,
            campaign_name   TEXT,
            ad_group_id     TEXT,
            ad_group_name   TEXT,
            advertised_sku  TEXT,
            advertised_asin TEXT,
            purchased_asin  TEXT,
            match_type      TEXT,
            keyword         TEXT,
            halo_sales      NUMERIC,
            halo_units      INT,
            halo_orders     INT,
            ingested_at     TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        ALTER TABLE ops_ads_purchased_daily ADD COLUMN IF NOT EXISTS ad_channel TEXT NOT NULL DEFAULT 'SP';
        CREATE INDEX IF NOT EXISTS idx_ops_ads_purch_date ON ops_ads_purchased_daily(report_date);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_purch_camp ON ops_ads_purchased_daily(campaign_id);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_purch_adv ON ops_ads_purchased_daily(advertised_asin);
    """,
    "ads_placement_daily": """
        CREATE TABLE IF NOT EXISTS ops_ads_placement_daily (
            source_file    TEXT NOT NULL,
            line_no        INT  NOT NULL,
            data           JSONB NOT NULL,
            report_date    TEXT,
            profile_id     BIGINT,
            ad_channel     TEXT NOT NULL DEFAULT 'SP',
            campaign_id    TEXT,
            campaign_name  TEXT,
            campaign_state TEXT,
            placement      TEXT,
            impressions    INT,
            clicks         INT,
            spend          NUMERIC,
            orders         INT,
            sales          NUMERIC,
            units          INT,
            acos           NUMERIC,
            ctr            NUMERIC,
            cpc            NUMERIC,
            ingested_at    TIMESTAMPTZ DEFAULT now(),
            PRIMARY KEY (source_file, line_no)
        );
        ALTER TABLE ops_ads_placement_daily ADD COLUMN IF NOT EXISTS ad_channel TEXT NOT NULL DEFAULT 'SP';
        ALTER TABLE ops_ads_placement_daily ADD COLUMN IF NOT EXISTS units INT;
        CREATE INDEX IF NOT EXISTS idx_ops_ads_place_date ON ops_ads_placement_daily(report_date);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_place_camp ON ops_ads_placement_daily(campaign_id);
        CREATE INDEX IF NOT EXISTS idx_ops_ads_place_pl ON ops_ads_placement_daily(placement);
    """,
}

GRANT_SQL = """
GRANT SELECT ON ops_ads_profiles, ops_ads_daily, ops_ads_keywords, ops_ads_sku_daily,
                   ops_ads_purchased_daily, ops_ads_placement_daily TO app_reader;
"""

# 业务键跨文件去重：同一报表日同一 campaign / 关键词可能被多次拉取，保留 source_file 最新的行
DEDUP_BY_TABLE = {
    "ads_daily": """
DELETE FROM ops_ads_daily WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY report_date, ad_channel, COALESCE(campaign_id,'')
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_ads_daily
    ) t WHERE rn > 1
);""",
    "ads_keywords": """
DELETE FROM ops_ads_keywords WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY report_date, ad_channel, COALESCE(campaign_id,''),
                                  COALESCE(keyword,''), COALESCE(match_type,'')
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_ads_keywords
    ) t WHERE rn > 1
);""",
    "ads_sku_daily": """
DELETE FROM ops_ads_sku_daily WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY report_date, ad_channel, COALESCE(sku,''), COALESCE(asin,''),
                                  COALESCE(campaign_id,'')
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_ads_sku_daily
    ) t WHERE rn > 1
);""",
    "ads_purchased_daily": """
DELETE FROM ops_ads_purchased_daily WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY report_date, ad_channel, COALESCE(campaign_id,''),
                                  COALESCE(advertised_asin,''), COALESCE(purchased_asin,''),
                                  COALESCE(ad_group_id,'')
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_ads_purchased_daily
    ) t WHERE rn > 1
);""",
    "ads_placement_daily": """
DELETE FROM ops_ads_placement_daily WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY report_date, ad_channel, COALESCE(campaign_id,''),
                                  COALESCE(placement,'')
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM ops_ads_placement_daily
    ) t WHERE rn > 1
);""",
}
DEDUP_SQL = "\n".join(DEDUP_BY_TABLE.values())

UPSERT_SQL = {
    "ads_profiles": """
        INSERT INTO ops_ads_profiles
            (source_file, line_no, data, profile_id, country_code, currency_code,
             timezone, account_info, fetched_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (profile_id) DO UPDATE SET
            source_file = EXCLUDED.source_file,
            line_no = EXCLUDED.line_no,
            data = EXCLUDED.data,
            country_code = EXCLUDED.country_code,
            currency_code = EXCLUDED.currency_code,
            timezone = EXCLUDED.timezone,
            account_info = EXCLUDED.account_info,
            fetched_at = EXCLUDED.fetched_at,
            ingested_at = now()
    """,
    "ads_daily": """
        INSERT INTO ops_ads_daily
            (source_file, line_no, data, report_date, profile_id, ad_channel, campaign_id, campaign_name,
             campaign_state, targeting_type, impressions, clicks, spend, orders, sales,
             acos, ctr, cpc)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            report_date = EXCLUDED.report_date,
            profile_id = EXCLUDED.profile_id,
            ad_channel = EXCLUDED.ad_channel,
            campaign_id = EXCLUDED.campaign_id,
            campaign_name = EXCLUDED.campaign_name,
            campaign_state = EXCLUDED.campaign_state,
            targeting_type = EXCLUDED.targeting_type,
            impressions = EXCLUDED.impressions,
            clicks = EXCLUDED.clicks,
            spend = EXCLUDED.spend,
            orders = EXCLUDED.orders,
            sales = EXCLUDED.sales,
            acos = EXCLUDED.acos,
            ctr = EXCLUDED.ctr,
            cpc = EXCLUDED.cpc,
            ingested_at = now()
    """,
    "ads_keywords": """
        INSERT INTO ops_ads_keywords
            (source_file, line_no, data, report_date, profile_id, ad_channel, campaign_id, campaign_name,
             ad_group_id, ad_group_name, keyword, match_type, impressions, clicks, spend,
             orders, sales, acos, ctr, cpc)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            report_date = EXCLUDED.report_date,
            profile_id = EXCLUDED.profile_id,
            ad_channel = EXCLUDED.ad_channel,
            campaign_id = EXCLUDED.campaign_id,
            campaign_name = EXCLUDED.campaign_name,
            ad_group_id = EXCLUDED.ad_group_id,
            ad_group_name = EXCLUDED.ad_group_name,
            keyword = EXCLUDED.keyword,
            match_type = EXCLUDED.match_type,
            impressions = EXCLUDED.impressions,
            clicks = EXCLUDED.clicks,
            spend = EXCLUDED.spend,
            orders = EXCLUDED.orders,
            sales = EXCLUDED.sales,
            acos = EXCLUDED.acos,
            ctr = EXCLUDED.ctr,
            cpc = EXCLUDED.cpc,
            ingested_at = now()
    """,
    "ads_sku_daily": """
        INSERT INTO ops_ads_sku_daily
            (source_file, line_no, data, report_date, profile_id, ad_channel, sku, asin,
             campaign_id, campaign_name, impressions, clicks, spend, orders, sales,
             acos, ctr, cpc)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            report_date = EXCLUDED.report_date,
            profile_id = EXCLUDED.profile_id,
            ad_channel = EXCLUDED.ad_channel,
            sku = EXCLUDED.sku,
            asin = EXCLUDED.asin,
            campaign_id = EXCLUDED.campaign_id,
            campaign_name = EXCLUDED.campaign_name,
            impressions = EXCLUDED.impressions,
            clicks = EXCLUDED.clicks,
            spend = EXCLUDED.spend,
            orders = EXCLUDED.orders,
            sales = EXCLUDED.sales,
            acos = EXCLUDED.acos,
            ctr = EXCLUDED.ctr,
            cpc = EXCLUDED.cpc,
            ingested_at = now()
    """,
    "ads_purchased_daily": """
        INSERT INTO ops_ads_purchased_daily
            (source_file, line_no, data, report_date, profile_id, ad_channel, campaign_id, campaign_name,
             ad_group_id, ad_group_name, advertised_sku, advertised_asin, purchased_asin,
             match_type, keyword, halo_sales, halo_units, halo_orders)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            report_date = EXCLUDED.report_date,
            profile_id = EXCLUDED.profile_id,
            ad_channel = EXCLUDED.ad_channel,
            campaign_id = EXCLUDED.campaign_id,
            campaign_name = EXCLUDED.campaign_name,
            ad_group_id = EXCLUDED.ad_group_id,
            ad_group_name = EXCLUDED.ad_group_name,
            advertised_sku = EXCLUDED.advertised_sku,
            advertised_asin = EXCLUDED.advertised_asin,
            purchased_asin = EXCLUDED.purchased_asin,
            match_type = EXCLUDED.match_type,
            keyword = EXCLUDED.keyword,
            halo_sales = EXCLUDED.halo_sales,
            halo_units = EXCLUDED.halo_units,
            halo_orders = EXCLUDED.halo_orders,
            ingested_at = now()
    """,
    "ads_placement_daily": """
        INSERT INTO ops_ads_placement_daily
            (source_file, line_no, data, report_date, profile_id, ad_channel,
             campaign_id, campaign_name, campaign_state, placement,
             impressions, clicks, spend, orders, sales, units, acos, ctr, cpc)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_file, line_no) DO UPDATE SET
            data = EXCLUDED.data,
            report_date = EXCLUDED.report_date,
            profile_id = EXCLUDED.profile_id,
            ad_channel = EXCLUDED.ad_channel,
            campaign_id = EXCLUDED.campaign_id,
            campaign_name = EXCLUDED.campaign_name,
            campaign_state = EXCLUDED.campaign_state,
            placement = EXCLUDED.placement,
            impressions = EXCLUDED.impressions,
            clicks = EXCLUDED.clicks,
            spend = EXCLUDED.spend,
            orders = EXCLUDED.orders,
            sales = EXCLUDED.sales,
            units = EXCLUDED.units,
            acos = EXCLUDED.acos,
            ctr = EXCLUDED.ctr,
            cpc = EXCLUDED.cpc,
            ingested_at = now()
    """,
}


def load_env():
    env = {}
    if not os.path.exists(ENV_PATH):
        print("[ERROR] %s 不存在" % ENV_PATH)
        sys.exit(1)
    with open(ENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def table_of(api):
    """api 目录名 -> 数据库表名"""
    return api.replace("ads_", "ops_ads_", 1)


def iter_files(since_hours=48, only=None):
    """返回 (相对路径, 绝对路径)；只取最近 since_hours 小时的新文件（增量）。
    only 指定时只扫描该 api 目录。"""
    cutoff = time.time() - since_hours * 3600
    out = []
    for api in ([only] if only else API_DIRS):
        api_dir = os.path.join(DATA_DIR, api)
        if not os.path.isdir(api_dir):
            continue
        for day in sorted(os.listdir(api_dir)):
            day_dir = os.path.join(api_dir, day)
            if not os.path.isdir(day_dir):
                continue
            for fn in sorted(os.listdir(day_dir)):
                fp = os.path.join(day_dir, fn)
                if fn.endswith(".jsonl") and os.path.getmtime(fp) >= cutoff:
                    out.append(("%s/%s/%s" % (api, day, fn), fp))
    return out


def build_row(api, rel, line_no, rec):
    if api == "ads_profiles":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("profile_id"),
            rec.get("country_code"),
            rec.get("currency_code"),
            rec.get("timezone"),
            json.dumps(rec.get("account_info") or {}, ensure_ascii=False),
            rec.get("fetched_at"),
        )
    if api == "ads_daily":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("report_date"), rec.get("profile_id"),
            rec.get("ad_channel") or "SP",
            rec.get("campaign_id"),
            rec.get("campaign_name"), rec.get("campaign_state"), rec.get("targeting_type"),
            rec.get("impressions"), rec.get("clicks"), rec.get("spend"),
            rec.get("orders"), rec.get("sales"),
            rec.get("acos"), rec.get("ctr"), rec.get("cpc"),
        )
    if api == "ads_keywords":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("report_date"), rec.get("profile_id"),
            rec.get("ad_channel") or "SP",
            rec.get("campaign_id"),
            rec.get("campaign_name"), rec.get("ad_group_id"), rec.get("ad_group_name"),
            rec.get("keyword"), rec.get("match_type"),
            rec.get("impressions"), rec.get("clicks"), rec.get("spend"),
            rec.get("orders"), rec.get("sales"),
            rec.get("acos"), rec.get("ctr"), rec.get("cpc"),
        )
    if api == "ads_sku_daily":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("report_date"), rec.get("profile_id"),
            rec.get("ad_channel") or "SP",
            rec.get("sku"), rec.get("asin"),
            rec.get("campaign_id"), rec.get("campaign_name"),
            rec.get("impressions"), rec.get("clicks"), rec.get("spend"),
            rec.get("orders"), rec.get("sales"),
            rec.get("acos"), rec.get("ctr"), rec.get("cpc"),
        )
    if api == "ads_purchased_daily":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("report_date"), rec.get("profile_id"),
            rec.get("ad_channel") or "SP",
            rec.get("campaign_id"), rec.get("campaign_name"),
            rec.get("ad_group_id"), rec.get("ad_group_name"),
            rec.get("advertised_sku"), rec.get("advertised_asin"), rec.get("purchased_asin"),
            rec.get("match_type"), rec.get("keyword"),
            rec.get("halo_sales"), rec.get("halo_units"), rec.get("halo_orders"),
        )
    if api == "ads_placement_daily":
        return (
            rel, line_no, json.dumps(rec, ensure_ascii=False),
            rec.get("report_date"), rec.get("profile_id"),
            rec.get("ad_channel") or "SP",
            rec.get("campaign_id"), rec.get("campaign_name"), rec.get("campaign_state"),
            rec.get("placement"),
            rec.get("impressions"), rec.get("clicks"), rec.get("spend"),
            rec.get("orders"), rec.get("sales"), rec.get("units"),
            rec.get("acos"), rec.get("ctr"), rec.get("cpc"),
        )
    raise ValueError("unknown api %s" % api)


def main():
    only = None
    _argv = sys.argv[1:]
    if "--only" in _argv:
        _i = _argv.index("--only")
        if _i + 1 >= len(_argv):
            print("[ERROR] --only 需要一个参数: %s" % ", ".join(API_DIRS))
            sys.exit(1)
        only = _argv[_i + 1]
        if only not in API_DIRS:
            print("[ERROR] 未知 --only=%s，可选: %s" % (only, ", ".join(API_DIRS)))
            sys.exit(1)
        print("[INFO] 仅同步 %s" % only)

    env = load_env()
    host = env.get("RDS_HOST")
    port = int(env.get("RDS_PORT", "5432"))
    db = env.get("RDS_DB")
    user = env.get("RDS_USER")
    password = env.get("RDS_PASSWORD")
    missing = [k for k, v in {"RDS_HOST": host, "RDS_DB": db, "RDS_USER": user, "RDS_PASSWORD": password}.items() if not v]
    if missing:
        print("[ERROR] .env 缺少 RDS 配置: %s" % ", ".join(missing))
        sys.exit(1)

    try:
        import psycopg2
        from psycopg2.extras import execute_batch
    except ImportError:
        print("[ERROR] 需要 psycopg2")
        sys.exit(1)

    socket.setdefaulttimeout(120)
    conn = psycopg2.connect(host=host, port=port, dbname=db, user=user, password=password,
                             connect_timeout=20, options="-c statement_timeout=120000")
    conn.autocommit = False
    cur = conn.cursor()

    ddl_keys = [only] if only else list(TABLE_DDL.keys())
    for k in ddl_keys:
        cur.execute(TABLE_DDL[k])
    try:
        cur.execute(GRANT_SQL)
    except Exception as e:
        print("[WARN] 授权跳过: %s" % str(e)[:200])
    conn.commit()

    files = iter_files(only=only)
    if not files:
        print("[INFO] ads 目录下最近 48 小时无 JSONL 文件（consent 未完成，属预期）")
    total = {a: 0 for a in ddl_keys}
    for rel, abs_path in files:
        api = rel.split("/")[0]
        inserted, skipped = 0, 0
        try:
            params_list = []
            with open(abs_path, "r", encoding="utf-8") as f:
                for line_no, line in enumerate(f, start=1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        if not isinstance(rec, dict):
                            skipped += 1
                            continue
                    except json.JSONDecodeError:
                        skipped += 1
                        continue
                    params_list.append(build_row(api, rel, line_no, rec))
            if params_list:
                execute_batch(cur, UPSERT_SQL[api], params_list, page_size=200)
                inserted = len(params_list)
            conn.commit()
            total[api] += inserted
            print("[OK] %s: 处理 %d 行 (跳过 %d)" % (rel, inserted, skipped))
        except Exception as e:
            conn.rollback()
            print("[WARN] %s: 失败跳过: %s" % (rel, e))

    try:
        if only:
            _dedup = DEDUP_BY_TABLE.get(only)
            if _dedup:
                cur.execute(_dedup)
        else:
            cur.execute(DEDUP_SQL)
        conn.commit()
    except Exception as e:
        print("[WARN] 去重跳过: %s" % str(e)[:200])

    check_apis = [only] if only else API_DIRS
    for api in check_apis:
        table = table_of(api)
        cur.execute("SELECT count(*) FROM %s" % table)
        print("[CHECK] %s: %d 行" % (table, cur.fetchone()[0]))
    conn.close()
    print("[DONE] ads 同步完成 profiles=%d daily=%d keywords=%d sku=%d purchased=%d placement=%d"
          % (total.get("ads_profiles", 0), total.get("ads_daily", 0),
             total.get("ads_keywords", 0), total.get("ads_sku_daily", 0),
             total.get("ads_purchased_daily", 0), total.get("ads_placement_daily", 0)))


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
