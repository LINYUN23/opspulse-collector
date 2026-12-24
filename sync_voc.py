#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 客户之声（VOC）同步：jsonl -> RDS ops_voc_topics
表结构：
  ops_voc_topics(source_file text, line_no int,
    asin text, item_name text, topic_type text, sort_by text, topic_label text,
    subtopics jsonb, mentions int, occurrence_pct numeric, star_rating_impact numeric,
    browse_star_impact numeric, browse_occurrence_pct numeric, snippets jsonb,
    date_start text, date_end text, fetched_at text,
    PRIMARY KEY (source_file, line_no))
运行：python3 sync_voc.py [date YYYYMMDD]  （默认昨天，便于 cron 次日补跑）
"""
import json
import os
import sys
import time

ENV_PATH = "/opt/opspulse/collector/.env"
DATA_ROOT = "/opt/opspulse/data"
DEFAULT_DAYS = 7  # 默认回扫 7 天，容忍 cron 补跑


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


def collect_files(days=DEFAULT_DAYS):
    files = []
    base = os.path.join(DATA_ROOT, "voc")
    if not os.path.isdir(base):
        return files
    for day in range(days + 1):
        d = os.path.join(base, time.strftime("%Y%m%d", time.gmtime(time.time() - day * 86400)))
        if os.path.isdir(d):
            for fn in sorted(os.listdir(d)):
                if fn.endswith(".jsonl"):
                    files.append(os.path.join(d, fn))
    return files


def ingest(env):
    import psycopg2
    conn = psycopg2.connect(host=env.get("RDS_HOST"), port=env.get("RDS_PORT", "5432"),
                            dbname=env.get("RDS_DB"), user=env.get("RDS_USER"),
                            password=env.get("RDS_PASSWORD"), connect_timeout=15)
    conn.autocommit = False
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ops_voc_topics (
            source_file text NOT NULL,
            line_no int NOT NULL,
            asin text,
            item_name text,
            topic_type text,
            sort_by text,
            topic_label text,
            subtopics jsonb,
            mentions int,
            occurrence_pct numeric,
            star_rating_impact numeric,
            browse_star_impact numeric,
            browse_occurrence_pct numeric,
            snippets jsonb,
            date_start text,
            date_end text,
            fetched_at text,
            PRIMARY KEY (source_file, line_no)
        )""")
    conn.commit()

    files = collect_files()
    total = 0
    for path in files:
        fn = os.path.basename(path)
        with open(path, "r", encoding="utf-8") as f:
            for line_no, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                cur.execute("""
                    INSERT INTO ops_voc_topics
                        (source_file, line_no, asin, item_name, topic_type, sort_by,
                         topic_label, subtopics, mentions, occurrence_pct,
                         star_rating_impact, browse_star_impact, browse_occurrence_pct,
                         snippets, date_start, date_end, fetched_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (source_file, line_no) DO UPDATE SET
                        asin=EXCLUDED.asin, item_name=EXCLUDED.item_name,
                        topic_type=EXCLUDED.topic_type, sort_by=EXCLUDED.sort_by,
                        topic_label=EXCLUDED.topic_label, subtopics=EXCLUDED.subtopics,
                        mentions=EXCLUDED.mentions, occurrence_pct=EXCLUDED.occurrence_pct,
                        star_rating_impact=EXCLUDED.star_rating_impact,
                        browse_star_impact=EXCLUDED.browse_star_impact,
                        browse_occurrence_pct=EXCLUDED.browse_occurrence_pct,
                        snippets=EXCLUDED.snippets, date_start=EXCLUDED.date_start,
                        date_end=EXCLUDED.date_end, fetched_at=EXCLUDED.fetched_at
                """, (
                    fn, line_no,
                    r.get("asin"), r.get("item_name"), r.get("topic_type"), r.get("sort_by"),
                    r.get("topic_label"),
                    json.dumps(r.get("subtopics") or [], ensure_ascii=False),
                    r.get("mentions"), r.get("occurrence_pct"),
                    r.get("star_rating_impact"), r.get("browse_star_impact"),
                    r.get("browse_occurrence_pct"),
                    json.dumps(r.get("snippets") or [], ensure_ascii=False),
                    r.get("date_start"), r.get("date_end"),
                    time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()),
                ))
                total += 1
    conn.commit()
    cur.execute("SELECT COUNT(*) FROM ops_voc_topics")
    rows = cur.fetchone()[0]
    cur.execute("SELECT COUNT(DISTINCT asin) FROM ops_voc_topics")
    asins = cur.fetchone()[0]
    conn.close()
    print("synced=%d rows, files=%d, table_total=%d, asins=%d" % (total, len(files), rows, asins))
    return total


if __name__ == "__main__":
    env = load_env()
    try:
        ingest(env)
    except Exception as e:
        print("[FAIL] %s" % e)
        sys.exit(1)
