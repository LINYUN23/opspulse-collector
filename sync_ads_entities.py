#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 广告实体快照 -> opspulse 库 ops_ads_entities 同步器
模式照抄 sync_ads.py：flock 防并发、iter_files 增量、幂等主键 (source_file, line_no)
宽表：campaign/adgroup/target/productad/keyword/negkw/negtarget 各填各列，raw 保留原 JSON。
新增 ad_channel（SP/SD/SB），历史行默认 SP。
完成后回调 rankpulse-api 内部触发端点（SP_TRIGGER_TOKEN），驱动昨日数据到齐判定。
"""
import fcntl
import json
import os
import sys
import traceback
import urllib.request

import psycopg2
import psycopg2.extras

import ad_channels

_LOCK_FILE = open("/tmp/opspulse_sync_entities.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 sync_entities 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")
API_DIRS = ["ads_entities"]

TRIGGER_URL = "http://127.0.0.1:8080/sp/internal/advice-trigger"

# 17 个宽列的顺序（与 flatten 返回一致）
WIDE_COLS = [
    "campaign_id", "campaign_name", "campaign_state", "budget", "targeting_type",
    "ad_group_id", "ad_group_name", "adgroup_state", "default_bid",
    "target_id", "expression", "expression_type", "target_state", "bid",
    "keyword_id", "keyword_text", "match_type",
]


def load_env():
    env = {}
    with open(ENV_PATH, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


TABLE_DDL = """
CREATE TABLE IF NOT EXISTS ops_ads_entities (
    source_file    TEXT NOT NULL,
    line_no        INT  NOT NULL,
    profile_id     BIGINT NOT NULL,
    entity_type    TEXT NOT NULL,
    ad_channel     TEXT NOT NULL DEFAULT 'SP',
    fetch_date     DATE NOT NULL,
    campaign_id    BIGINT,
    campaign_name  TEXT,
    campaign_state TEXT,
    budget         NUMERIC(14,2),
    targeting_type TEXT,
    ad_group_id    BIGINT,
    ad_group_name  TEXT,
    adgroup_state  TEXT,
    default_bid    NUMERIC(14,2),
    target_id      BIGINT,
    expression     TEXT,
    expression_type TEXT,
    target_state   TEXT,
    bid            NUMERIC(14,2),
    keyword_id     BIGINT,
    keyword_text   TEXT,
    match_type     TEXT,
    raw            JSONB,
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_file, line_no)
);
-- 兼容已存在的旧表：补 ad_channel 列
ALTER TABLE ops_ads_entities ADD COLUMN IF NOT EXISTS ad_channel TEXT NOT NULL DEFAULT 'SP';
CREATE INDEX IF NOT EXISTS idx_ops_entities_camp
    ON ops_ads_entities(ad_channel, entity_type, profile_id, fetch_date);
GRANT SELECT ON ops_ads_entities TO app_reader;
"""

UPSERT_SQL = """
INSERT INTO ops_ads_entities
    (source_file, line_no, profile_id, entity_type, ad_channel, fetch_date,
     campaign_id, campaign_name, campaign_state, budget, targeting_type,
     ad_group_id, ad_group_name, adgroup_state, default_bid,
     target_id, expression, expression_type, target_state, bid,
     keyword_id, keyword_text, match_type, raw)
VALUES %s
ON CONFLICT (source_file, line_no) DO UPDATE SET
    profile_id=EXCLUDED.profile_id, entity_type=EXCLUDED.entity_type,
    ad_channel=EXCLUDED.ad_channel, fetch_date=EXCLUDED.fetch_date,
    campaign_id=EXCLUDED.campaign_id, campaign_name=EXCLUDED.campaign_name,
    campaign_state=EXCLUDED.campaign_state, budget=EXCLUDED.budget, targeting_type=EXCLUDED.targeting_type,
    ad_group_id=EXCLUDED.ad_group_id, ad_group_name=EXCLUDED.ad_group_name,
    adgroup_state=EXCLUDED.adgroup_state, default_bid=EXCLUDED.default_bid,
    target_id=EXCLUDED.target_id, expression=EXCLUDED.expression, expression_type=EXCLUDED.expression_type,
    target_state=EXCLUDED.target_state, bid=EXCLUDED.bid,
    keyword_id=EXCLUDED.keyword_id, keyword_text=EXCLUDED.keyword_text, match_type=EXCLUDED.match_type,
    raw=EXCLUDED.raw;
"""


def _empty():
    return [None] * len(WIDE_COLS)


def flatten(rec):
    """rec: {profile_id, fetch_date, entity_type, ad_channel, row} -> 17 宽列元组"""
    t = rec["entity_type"]
    r = rec.get("row") or {}
    w = _empty()

    def setc(key, val):
        w[WIDE_COLS.index(key)] = val

    if t == "campaign":
        setc("campaign_id", r.get("campaignId"))
        setc("campaign_name", r.get("name"))
        setc("campaign_state", r.get("state"))
        setc("budget", ad_channels.budget_amount(r))
        setc("targeting_type", ad_channels.first_present(r, "targetingType"))
    elif t == "adgroup":
        setc("campaign_id", r.get("campaignId"))
        setc("ad_group_id", r.get("adGroupId"))
        setc("ad_group_name", r.get("name"))
        setc("adgroup_state", r.get("state"))
        setc("default_bid", ad_channels.first_present(r, "defaultBid"))
    elif t == "target":
        setc("campaign_id", r.get("campaignId"))
        setc("ad_group_id", r.get("adGroupId"))
        setc("target_id", ad_channels.first_present(r, "targetId", "targetingId"))
        setc("expression", ad_channels.unified_target_expr(r))
        # 统一 API 用 targetType/targetDetails，旧结构用 expressionType
        setc("expression_type", r.get("expressionType") or r.get("targetType"))
        setc("target_state", r.get("state"))
        setc("bid", ad_channels.unified_bid(r))
        # THEME 定向：把 matchType 存到 match_type，便于按自动匹配识别
        td = r.get("targetDetails") or {}
        if td.get("themeTarget"):
            setc("match_type", td["themeTarget"].get("matchType"))
    elif t == "productad":
        setc("campaign_id", r.get("campaignId"))
        setc("ad_group_id", r.get("adGroupId"))
    elif t == "keyword":  # SB 老端点
        setc("campaign_id", r.get("campaignId"))
        setc("ad_group_id", r.get("adGroupId"))
        setc("keyword_id", r.get("keywordId"))
        setc("keyword_text", ad_channels.first_present(r, "keywordText", "keyword"))
        setc("match_type", r.get("matchType"))
        setc("target_state", r.get("state"))
        setc("bid", r.get("bid"))
    elif t == "negkw":
        setc("campaign_id", r.get("campaignId"))
        setc("ad_group_id", r.get("adGroupId"))
        setc("keyword_id", r.get("keywordId"))
        setc("keyword_text", ad_channels.first_present(r, "keywordText", "keyword"))
        setc("match_type", r.get("matchType"))
        setc("target_state", r.get("state"))
    elif t == "negtarget":
        setc("campaign_id", r.get("campaignId"))
        setc("ad_group_id", r.get("adGroupId"))
        setc("target_id", ad_channels.first_present(r, "targetId", "targetingId"))
        setc("expression", ad_channels.expr_text(r.get("expression")))
        setc("expression_type", r.get("expressionType"))
        setc("target_state", r.get("state"))
    else:
        raise ValueError("unknown entity_type %s" % t)
    return tuple(w)


def iter_files():
    for d in API_DIRS:
        root = os.path.join(DATA_DIR, d)
        if not os.path.isdir(root):
            continue
        for day in sorted(os.listdir(root)):
            p = os.path.join(root, day)
            if not os.path.isdir(p):
                continue
            for fn in sorted(os.listdir(p)):
                if fn.endswith(".done"):
                    continue
                yield os.path.join(p, fn)


def trigger_api(env):
    token = env.get("SP_TRIGGER_TOKEN", "")
    if not token:
        return
    try:
        req = urllib.request.Request(TRIGGER_URL, data=b"{}",
                                     headers={"Content-Type": "application/json",
                                              "Authorization": "Bearer " + token})
        urllib.request.urlopen(req, timeout=30)
    except Exception as e:
        print("[WARN] advice-trigger 回调失败: %s" % e)


def main():
    env = load_env()
    conn = psycopg2.connect(host=env["RDS_HOST"], port=env["RDS_PORT"], dbname=env["RDS_DB"],
                            user=env["RDS_USER"], password=env["RDS_PASSWORD"])
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(TABLE_DDL)

    total, ok, fail = 0, 0, 0
    for path in iter_files():
        total += 1
        try:
            rows = []
            with open(path, encoding="utf-8") as f:
                for i, line in enumerate(f):
                    line = line.strip()
                    if not line:
                        continue
                    rec = json.loads(line)
                    channel = rec.get("ad_channel", "SP")
                    flat = flatten(rec)
                    rows.append((path, i + 1, rec["profile_id"], rec["entity_type"], channel,
                                 rec["fetch_date"], *flat,
                                 json.dumps(rec.get("row") or {}, ensure_ascii=False)))
            if rows:
                psycopg2.extras.execute_values(cur, UPSERT_SQL, rows, page_size=200)
            ok += 1
            os.rename(path, path + ".done")
        except Exception:
            fail += 1
            traceback.print_exc()
    print("[OK] files=%d ok=%d fail=%d" % (total, ok, fail))
    trigger_api(env)
    cur.close()
    conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(0)
