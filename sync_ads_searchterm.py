#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 搜索词级广告数据 -> amazontracker 库 sp_lex_api 同步器（阶段一）
模式照抄 sync_ads.py：
- fcntl flock 防并发；iter_files(since_hours=48) 增量；per-file try/except + rollback
- sp_lex_api 以 (source_file, line_no) 为幂等主键 ON CONFLICT DO UPDATE
- 业务键 (owner,store,asin,term,date) 跨文件去重，保留 source_file 最新
- adGroup -> ASIN 映射：同 adGroup 取 impressions 最大的 asin（ads_asin_map 落盘）
- fam 推导：keyword 列含 targeting 表达式文本时归入 close/substitutes/loose/complements
- 完成后触发 rankpulse-api 词分级重算（node rebuildTiers，仅本机）

凭证：/opt/opspulse/collector/.env 追加 AT_DB / AT_USER / AT_PASSWORD
      （amazontracker 库，同步器专用读写用户）
"""
import json
import os
import sys
import time
import fcntl
import traceback
import subprocess

_LOCK_FILE = open("/tmp/opspulse_sync_searchterm.lock", "w")
try:
    fcntl.flock(_LOCK_FILE, fcntl.LOCK_EX | fcntl.LOCK_NB)
except OSError:
    print("[SKIP] 已有 sync_searchterm 实例在运行，本次跳过")
    sys.exit(0)

BASE_DIR = "/opt/opspulse"
DATA_DIR = os.path.join(BASE_DIR, "data")
ENV_PATH = os.path.join(BASE_DIR, "collector", ".env")

API_DIRS = ["ads_searchterm", "ads_asin_map"]

DEDUP_SQL = """
DELETE FROM sp_lex_api WHERE ctid IN (
    SELECT ctid FROM (
        SELECT ctid,
               row_number() OVER (PARTITION BY owner_user_id, store_id, asin, term, date
                                  ORDER BY source_file DESC, line_no DESC) rn
        FROM sp_lex_api
    ) t WHERE rn > 1
);
"""

UPSERT_SQL = """
INSERT INTO sp_lex_api
    (source_file, line_no, owner_user_id, store_id, profile_id, date, asin, term,
     match_type, fam, campaign_id, campaign_name, ad_group_id, ad_group_name,
     keyword_id, keyword, impressions, clicks, cost, orders, sales, units, raw)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
ON CONFLICT (source_file, line_no) DO UPDATE SET
    owner_user_id = EXCLUDED.owner_user_id,
    store_id      = EXCLUDED.store_id,
    profile_id    = EXCLUDED.profile_id,
    date          = EXCLUDED.date,
    asin          = EXCLUDED.asin,
    term          = EXCLUDED.term,
    match_type    = EXCLUDED.match_type,
    fam           = EXCLUDED.fam,
    campaign_id   = EXCLUDED.campaign_id,
    campaign_name = EXCLUDED.campaign_name,
    ad_group_id   = EXCLUDED.ad_group_id,
    ad_group_name = EXCLUDED.ad_group_name,
    keyword_id    = EXCLUDED.keyword_id,
    keyword       = EXCLUDED.keyword,
    impressions   = EXCLUDED.impressions,
    clicks        = EXCLUDED.clicks,
    cost          = EXCLUDED.cost,
    orders        = EXCLUDED.orders,
    sales         = EXCLUDED.sales,
    units         = EXCLUDED.units,
    raw           = EXCLUDED.raw,
    ingested_at   = now()
"""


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


def iter_files(since_hours=48):
    cutoff = time.time() - since_hours * 3600
    out = []
    for api in API_DIRS:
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


def fam_of(keyword_text, match_type):
    """自动组 targeting 表达式 -> close/sub/loose/comp；手动组 -> matchType 小写；都无 -> None"""
    if keyword_text:
        kw = str(keyword_text).lower()
        if "loose-match" in kw:
            return "loose"
        if "close-match" in kw:
            return "close"
        if "substitutes" in kw:
            return "sub"
        if "complements" in kw:
            return "comp"
    if match_type:
        return str(match_type).lower()
    return None


def num(v):
    try:
        if v is None or v == "":
            return 0
        return float(v)
    except (TypeError, ValueError):
        return 0


def main():
    env = load_env()
    since_hours = int(os.environ.get("SYNC_SINCE_HOURS", "48"))
    try:
        import psycopg2
    except ImportError:
        print("[ERROR] 需要 psycopg2")
        sys.exit(1)

    conn = psycopg2.connect(
        host=env["RDS_HOST"], port=int(env.get("RDS_PORT", "5432")),
        dbname=env.get("AT_DB", "amazontracker"),
        user=env["AT_USER"], password=env["AT_PASSWORD"],
        connect_timeout=20, options="-c statement_timeout=120000")
    cur = conn.cursor()

    # profile -> (owner, store) 映射（本机 RDS 查一次）
    cur.execute("SELECT profile_id, owner_user_id, store_id FROM sp_api_profile_map")
    profile_map = {row[0]: (row[1], row[2]) for row in cur.fetchall()}
    if not profile_map:
        print("[WARN] sp_api_profile_map 为空，跳过")
        conn.close()
        sys.exit(0)

    # adGroup -> 曝光最多的 asin
    asin_map = {}
    for rel, fp in iter_files(since_hours):
        if rel.split("/", 1)[0] != "ads_asin_map":
            continue
        try:
            with open(fp, encoding="utf-8") as f:
                for line in f:
                    rec = json.loads(line)
                    raw = rec.get("raw") or {}
                    ag = raw.get("adGroupId")
                    if not ag:
                        continue
                    imp = num(raw.get("impressions"))
                    asin = (raw.get("advertisedAsin") or raw.get("asin") or "").strip()
                    if ag not in asin_map or imp > asin_map[ag][1]:
                        asin_map[ag] = (asin, imp)
        except Exception as e:
            print("[WARN] asin_map 文件失败 %s %s" % (rel, str(e)[:120]))
    print("[MAP] adGroup->ASIN 共 %d 组" % len(asin_map))

    total = 0
    for rel, fp in iter_files(since_hours):
        if rel.split("/", 1)[0] != "ads_searchterm":
            continue
        try:
            with open(fp, encoding="utf-8") as f:
                lines = f.readlines()
            for i, line in enumerate(lines, 1):
                rec = json.loads(line)
                raw = rec.get("raw") or {}
                profile_id = rec.get("profile_id")
                mapping = profile_map.get(int(profile_id))
                if not mapping:
                    continue
                owner, store = mapping
                ag = raw.get("adGroupId")
                asin = asin_map.get(ag, ("", 0))[0]
                term = str(raw.get("searchTerm") or "").strip()
                if not term:
                    continue
                kw_text = raw.get("keyword")
                mt = (raw.get("matchType") or "").strip() or None
                fam = fam_of(kw_text, mt)
                cur.execute(UPSERT_SQL, (
                    rel, i, owner, store, profile_id,
                    rec.get("report_date"),
                    asin, term,
                    mt, fam,
                    raw.get("campaignId"), raw.get("campaignName"),
                    ag, raw.get("adGroupName"),
                    raw.get("keywordId"), kw_text,
                    int(num(raw.get("impressions"))), int(num(raw.get("clicks"))),
                    round(num(raw.get("cost")), 2),
                    int(num(raw.get("purchases14d"))), round(num(raw.get("sales14d")), 2),
                    int(num(raw.get("unitsSoldClicks14d"))),
                    json.dumps(raw, ensure_ascii=False),
                ))
                total += 1
            conn.commit()
            print("[OK] %s 处理 %d 行" % (rel, len(lines)))
        except Exception as e:
            conn.rollback()
            print("[ERROR] %s %s\n%s" % (rel, e, traceback.format_exc()[-300:]))

    cur.execute(DEDUP_SQL)
    conn.commit()
    print("[DEDUP] done, 累计 upsert %d 行" % total)

    # 触发词分级重算（每个 owner/store 一次，本机 node）
    cur.execute("SELECT DISTINCT owner_user_id, store_id FROM sp_api_profile_map")
    pairs = cur.fetchall()
    conn.close()

    for owner, store in pairs:
        try:
            cmd = ("cd /srv/rankpulse-api && set -a && . /etc/rankpulse-api.env && set +a && "
                   "node -e \"require('./src/sp.js').rebuildTiers(%d,%d).then(r=>{console.log('TIERS',JSON.stringify(r));process.exit(0)}).catch(e=>{console.error(e);process.exit(1)})\"" % (owner, store))
            r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=300)
            print("[TIERS] owner=%s store=%s rc=%s %s" % (owner, store, r.returncode, (r.stdout or r.stderr)[-200:]))
        except Exception as e:
            print("[TIERS-ERR] owner=%s store=%s %s" % (owner, store, str(e)[:200]))
    print("[DONE]")


if __name__ == "__main__":
    main()
