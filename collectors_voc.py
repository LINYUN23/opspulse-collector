#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 客户之声（Voice of Customer）采集器
- Customer Feedback API v2024-06-01：getItemReviewTopics
- 对 ops_pricing 中每个 ASIN 拉 10 正 + 10 负评论主题（MENTIONS 与 STAR_RATING_IMPACT 两种排序）
- 数据每周刷新（API 周更）；落盘 /opt/opspulse/data/voc/<YYYYMMDD>/<ts>.jsonl
- 单 ASIN 失败不中断；只读使用 auth.sp_get（env="na"），不修改共享文件。
"""
import json
import os
import sys
import time
import traceback
import urllib.parse

import auth

MARKETPLACE = "ATVPDKIKX0DER"
DATA_ROOT = "/opt/opspulse/data"
ENV_PATH = "/opt/opspulse/collector/.env"

SORTS = ("MENTIONS", "STAR_RATING_IMPACT")


def _today():
    return time.strftime("%Y%m%d", time.gmtime())


def _append(records):
    d = os.path.join(DATA_ROOT, "voc", _today())
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, time.strftime("%Y%m%d%H%M%S", time.gmtime()) + ".jsonl")
    with open(path, "a", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path, len(records)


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


def get_asins():
    """从 RDS ops_pricing 读全部 ASIN（读账号）"""
    env = load_env()
    try:
        import psycopg2
    except ImportError:
        return []
    conn = psycopg2.connect(host=env.get("RDS_HOST"), port=env.get("RDS_PORT", "5432"),
                            dbname=env.get("RDS_DB"), user=env.get("RDS_USER"),
                            password=env.get("RDS_PASSWORD"), connect_timeout=15)
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT asin FROM ops_pricing WHERE asin IS NOT NULL AND asin <> '' ORDER BY asin")
    out = [r[0] for r in cur.fetchall()]
    conn.close()
    return out


def pull_topics(asin):
    """getItemReviewTopics：MENTIONS + STAR_RATING_IMPACT 两次调用，合并同一主题去重"""
    out = []
    seen = set()
    for sort in SORTS:
        path = ("/customerFeedback/2024-06-01/items/%s/reviews/topics"
                "?marketplaceId=%s&sortBy=%s"
                % (urllib.parse.quote(asin, safe=""), MARKETPLACE, sort))
        st, body = auth.sp_get(path)
        if st == 204:
            print("[INFO] %s %s 无主题数据(204)" % (asin, sort))
            time.sleep(0.3)
            continue
        if st != 200:
            raise RuntimeError("getItemReviewTopics(%s,%s) HTTP %s: %s" % (asin, sort, st, body[:300]))
        data = json.loads(body)
        topics = data.get("topics", {}) or {}
        for side in ("positiveTopics", "negativeTopics"):
            for t in (topics.get(side) or []):
                label = t.get("topic") or ""
                key = (side, label)
                if key in seen:
                    continue
                seen.add(key)
                am = t.get("asinMetrics") or {}
                bm = t.get("browseNodeMetrics") or {}
                bm_impact = bm.get("starRatingImpact") or {}
                bm_occ = bm.get("occurrencePercentage") or {}
                out.append({
                    "asin": asin,
                    "item_name": data.get("itemName") or "",
                    "topic_type": "positive" if side == "positiveTopics" else "negative",
                    "sort_by": sort,
                    "topic_label": label,
                    "subtopics": t.get("subtopics") or [],
                    "mentions": am.get("numberOfMentions"),
                    "occurrence_pct": am.get("occurrencePercentage"),
                    "star_rating_impact": am.get("starRatingImpact"),
                    "browse_star_impact": bm_impact.get("allProducts"),
                    "browse_occurrence_pct": bm_occ.get("allProducts"),
                    "snippets": t.get("reviewSnippets") or [],
                    "date_start": (data.get("dateRange") or {}).get("startDate"),
                    "date_end": (data.get("dateRange") or {}).get("endDate"),
                })
        time.sleep(0.3)
    return out


def run():
    asins = get_asins()
    print("[INFO] ASIN 清单 %d 个: %s" % (len(asins), ",".join(asins)))
    records = []
    fail = 0
    for asin in asins:
        try:
            recs = pull_topics(asin)
            records.extend(recs)
            print("[OK] %s: %d 主题" % (asin, len(recs)))
        except Exception as e:
            fail += 1
            print("[WARN] %s 拉取失败: %s" % (asin, str(e)[:200]))
        time.sleep(0.3)
    if records:
        path, n = _append(records)
        print("[OK] %d 条 -> %s（失败 %d）" % (n, path, fail))
        return {"voc": "%d 条 -> %s" % (n, path)}
    print("[INFO] 本轮无记录，不写文件")
    return {"voc": "0 条（全部失败或空）"}


if __name__ == "__main__":
    try:
        for k, v in run().items():
            print("%-12s %s" % (k, v))
    except Exception as e:
        print("[FAIL] 客户之声采集异常: %s" % e)
        traceback.print_exc()
        sys.exit(0)
