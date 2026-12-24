#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
snapshot_poll.py — 广告实体快照轮询（准实时变更检测，替代 Marketing Stream）

每 5 分钟拉取 SP/SD/SB 全量实体，与 ops_ads_entity_current 基线对比，
检测新增 / 字段变更（state/bid/budget）/ 消失，区分人工(MANUAL)与自动(SELF)，
对人工变更写入 30 分钟冷静期，并幂等记录变更事件。

写库全部走批量（execute_values），把跨 SSH 隧道（高 RTT）的往返次数从
「每实体数条 SQL」压缩到「每类型固定几条 SQL」，避免实体增多时累计超时。

数据表：
- ops_ads_entity_current       实体最新状态（本模块建）
- ops_ads_entity_change_events 变更事件（entity_events.DDL_EVENTS）
- ops_ads_self_action_log      自动执行意图（执行器写，本模块读）
- ops_ads_entity_cooldown      人工冷静期（本模块写，调节引擎读）

用法：
  python3 snapshot_poll.py baseline   # 首次：只建 current 基线，不产生事件/冷静期
  python3 snapshot_poll.py            # 正常轮询（cron 调用）
"""
import hashlib
import json
import sys
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values

import ad_channels
import collectors_ads as cads
import entity_events

# ---------------------------------------------------------------- 建表
DDL_CURRENT = """
CREATE TABLE IF NOT EXISTS ops_ads_entity_current (
  profile_id    BIGINT NOT NULL,
  ad_channel    VARCHAR(8) NOT NULL,
  entity_type   VARCHAR(16) NOT NULL,
  entity_id     VARCHAR(32) NOT NULL,
  campaign_id   VARCHAR(32),
  ad_group_id   VARCHAR(32),
  state         VARCHAR(16),
  bid           NUMERIC(14,4),
  budget        NUMERIC(14,4),
  fingerprint   JSONB NOT NULL,
  raw           JSONB,
  present       BOOLEAN NOT NULL DEFAULT true,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (profile_id, ad_channel, entity_type, entity_id)
);
CREATE INDEX IF NOT EXISTS idx_current_present
  ON ops_ads_entity_current(present, last_seen_at);
"""

ALL_DDL = [DDL_CURRENT] + entity_events.ALL_DDL


def connect():
    cads._ENV = cads.load_env()
    env = cads._ENV
    return psycopg2.connect(host=env["RDS_HOST"], port=env["RDS_PORT"],
                            dbname=env["RDS_DB"], user=env["RDS_USER"],
                            password=env["RDS_PASSWORD"])


def ensure_tables(conn):
    with conn.cursor() as cur:
        for ddl in ALL_DDL:
            cur.execute(ddl)
    conn.commit()


# ---------------------------------------------------------------- 工具
def to_val(v):
    if v is None:
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def make_event_key(profile_id, channel, etype, eid, change_type, old, new):
    raw = "|".join([
        str(profile_id), channel, etype, eid, change_type,
        json.dumps(ad_channels.norm_num(old), ensure_ascii=False, sort_keys=True),
        json.dumps(ad_channels.norm_num(new), ensure_ascii=False, sort_keys=True)])
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def _parent_ids(r):
    camp = r.get("campaignId")
    ag = r.get("adGroupId")
    return (str(camp) if camp is not None else None,
            str(ag) if ag is not None else None)


def load_self_keys(cur, profile_id):
    """一次性读出该 profile 匹配窗口内的自动执行意图 (entity_id, change_type)。"""
    cur.execute("""
      SELECT entity_id, COALESCE(change_type, '')
      FROM ops_ads_self_action_log
      WHERE profile_id = %s
        AND action_at >= now() - (%s::int || ' minutes')::interval
    """, (profile_id, entity_events.SELF_MATCH_MINUTES))
    return {(eid, ct) for eid, ct in cur.fetchall()}


# ---------------------------------------------------------------- 单类型对比
def diff_one_type(conn, profile_id, channel, spec, rows, stats, verbose, self_keys):
    etype = spec["entity_type"]
    with conn.cursor() as cur:
        cur.execute("""
          SELECT entity_id, fingerprint, present
          FROM ops_ads_entity_current
          WHERE profile_id = %s AND ad_channel = %s AND entity_type = %s
        """, (profile_id, channel, etype))
        old_map = {eid: (fp, present) for eid, fp, present in cur.fetchall()}

    seen = {}
    for r in rows:
        eid = ad_channels.entity_id_of(etype, r)
        if eid:
            seen[eid] = r

    event_rows = []       # change_events 批量数据
    event_meta = {}       # event_key -> (source, eid)
    current_rows = []     # current 批量 upsert 数据
    removed_rows = []     # 消失实体键

    def add_event(eid, camp_id, ag_id, change_type, old, new, r):
        source = "SELF" if (eid, change_type) in self_keys else "MANUAL"
        key = make_event_key(profile_id, channel, etype, eid, change_type, old, new)
        event_rows.append((
            key, profile_id, channel, etype, eid, camp_id, ag_id,
            change_type, source, to_val(new), to_val(old),
            json.dumps(r, ensure_ascii=False) if r is not None else None))
        event_meta[key] = (source, eid, change_type, to_val(old), to_val(new))
        return source

    for eid, r in seen.items():
        new_fp = ad_channels.fingerprint_of(etype, r)
        camp_id, ag_id = _parent_ids(r)
        if eid not in old_map:
            src = add_event(eid, camp_id, ag_id, "CREATED", None, new_fp, r)
            stats["created"] += 1
            if verbose:
                print("  [CREATED] %s/%s %s src=%s" % (channel, etype, eid, src))
        else:
            old_fp, was_present = old_map[eid]
            if not was_present:
                add_event(eid, camp_id, ag_id, "RESTORED", old_fp, new_fp, r)
                stats["restored"] += 1
                if verbose:
                    print("  [RESTORED] %s/%s %s" % (channel, etype, eid))
            for field, ov, nv in ad_channels.diff_fingerprint(old_fp, new_fp):
                ct = ad_channels.FIELD_CHANGE_TYPE[field]
                src = add_event(eid, camp_id, ag_id, ct, ov, nv, r)
                stats["changed"] += 1
                if verbose:
                    print("  [%s] %s/%s %s: %s -> %s src=%s"
                          % (ct, channel, etype, eid, ov, nv, src))
        current_rows.append((
            profile_id, channel, etype, eid, camp_id, ag_id,
            new_fp.get("state"), ad_channels.norm_num(new_fp.get("bid")),
            ad_channels.norm_num(new_fp.get("budget")),
            json.dumps(new_fp, ensure_ascii=False),
            json.dumps(r, ensure_ascii=False), True))

    # 消失：仅当本次端点成功且实体此前 present
    for eid, (old_fp, was_present) in old_map.items():
        if eid in seen or not was_present:
            continue
        add_event(eid, None, None, "REMOVED", old_fp, None, None)
        removed_rows.append((profile_id, channel, etype, eid))
        stats["removed"] += 1
        if verbose:
            print("  [REMOVED] %s/%s %s" % (channel, etype, eid))

    stats["pulled"] += len(seen)

    with conn.cursor() as cur:
        # 1) 批量幂等写变更事件，RETURNING 拿到真正新插入的 key
        inserted = set()
        if event_rows:
            ev_sql = """
              INSERT INTO ops_ads_entity_change_events
                (event_key, profile_id, ad_channel, entity_type, entity_id,
                 campaign_id, ad_group_id, change_type, source,
                 new_value, previous_value, event_time, raw)
              VALUES %s
              ON CONFLICT (event_key) DO NOTHING
              RETURNING event_key
            """
            ev_template = ("(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now(), "
                           "%s::jsonb)")
            inserted = {row[0] for row in execute_values(
                cur, ev_sql, event_rows, template=ev_template, fetch=True)}

        # 2) 仅对新插入且 MANUAL 的事件批量写冷静期（同实体去重）
        if inserted:
            cooldown_until = (datetime.now(timezone.utc)
                              + timedelta(minutes=entity_events.COOLDOWN_MINUTES))
            cd_map = {}
            for key in inserted:
                source, eid, ct, old, new = event_meta[key]
                if source == "MANUAL" and eid not in cd_map:
                    cd_map[eid] = (
                        profile_id, channel, etype, eid, cooldown_until,
                        "%s %s->%s" % (ct, old, new))
            if cd_map:
                cd_sql = """
                  INSERT INTO ops_ads_entity_cooldown
                    (profile_id, ad_channel, entity_type, entity_id,
                     cooldown_until, reason, updated_at)
                  VALUES %s
                  ON CONFLICT (profile_id, ad_channel, entity_type, entity_id)
                  DO UPDATE SET cooldown_until = EXCLUDED.cooldown_until,
                    reason = EXCLUDED.reason, updated_at = now()
                """
                execute_values(cur, cd_sql, list(cd_map.values()),
                               template="(%s, %s, %s, %s, %s, %s, now())")

        # 3) 批量 upsert current
        if current_rows:
            cur_sql = """
              INSERT INTO ops_ads_entity_current
                (profile_id, ad_channel, entity_type, entity_id, campaign_id,
                 ad_group_id, state, bid, budget, fingerprint, raw, present,
                 first_seen_at, last_seen_at)
              VALUES %s
              ON CONFLICT (profile_id, ad_channel, entity_type, entity_id)
              DO UPDATE SET
                campaign_id = EXCLUDED.campaign_id,
                ad_group_id = EXCLUDED.ad_group_id,
                state = EXCLUDED.state, bid = EXCLUDED.bid,
                budget = EXCLUDED.budget,
                fingerprint = EXCLUDED.fingerprint, raw = EXCLUDED.raw,
                present = EXCLUDED.present, last_seen_at = now()
            """
            cur_template = ("(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, "
                            "%s::jsonb, %s, now(), now())")
            execute_values(cur, cur_sql, current_rows, template=cur_template)

        # 4) 批量标记消失
        if removed_rows:
            rm_sql = """
              UPDATE ops_ads_entity_current c SET present = false,
                last_seen_at = now()
              FROM (VALUES %s) AS v(profile_id, ad_channel, entity_type, entity_id)
              WHERE c.profile_id = v.profile_id::bigint
                AND c.ad_channel = v.ad_channel
                AND c.entity_type = v.entity_type
                AND c.entity_id = v.entity_id
            """
            execute_values(cur, rm_sql, removed_rows,
                           template="(%s, %s, %s, %s)")


# ---------------------------------------------------------------- 主流程
def poll_once(conn, profile_ids=None, verbose=True):
    ensure_tables(conn)
    if profile_ids is None:
        profile_ids = cads.load_profiles()
    stats = {"pulled": 0, "created": 0, "restored": 0,
             "changed": 0, "removed": 0, "errors": 0}
    for profile_id in profile_ids:
        profile_id = int(profile_id)
        with conn.cursor() as cur:
            self_keys = load_self_keys(cur, profile_id)
        for channel in ad_channels.ALL_CHANNELS:
            for spec in ad_channels.ENTITY_SPECS[channel]:
                try:
                    rows = ad_channels.pull_entities(
                        cads.ads_request, spec, profile_id)
                except Exception as e:
                    stats["errors"] += 1
                    if verbose:
                        print("  [ERROR] %s/%s: %s"
                              % (channel, spec["entity_type"], e))
                    continue  # 端点失败：跳过该类型，不判消失
                diff_one_type(conn, profile_id, channel, spec, rows,
                              stats, verbose, self_keys)
    conn.commit()
    return stats


def init_baseline(conn, profile_ids=None, verbose=True):
    """只建 current 基线，不产生事件、不设冷静期。"""
    ensure_tables(conn)
    if profile_ids is None:
        profile_ids = cads.load_profiles()
    current_rows = []
    for profile_id in profile_ids:
        profile_id = int(profile_id)
        for channel in ad_channels.ALL_CHANNELS:
            for spec in ad_channels.ENTITY_SPECS[channel]:
                etype = spec["entity_type"]
                try:
                    rows = ad_channels.pull_entities(
                        cads.ads_request, spec, profile_id)
                except Exception as e:
                    if verbose:
                        print("  [ERROR] %s/%s: %s" % (channel, etype, e))
                    continue
                for r in rows:
                    eid = ad_channels.entity_id_of(etype, r)
                    if not eid:
                        continue
                    fp = ad_channels.fingerprint_of(etype, r)
                    camp_id, ag_id = _parent_ids(r)
                    current_rows.append((
                        profile_id, channel, etype, eid, camp_id, ag_id,
                        fp.get("state"), ad_channels.norm_num(fp.get("bid")),
                        ad_channels.norm_num(fp.get("budget")),
                        json.dumps(fp, ensure_ascii=False),
                        json.dumps(r, ensure_ascii=False), True))
    with conn.cursor() as cur:
        if current_rows:
            cur_sql = """
              INSERT INTO ops_ads_entity_current
                (profile_id, ad_channel, entity_type, entity_id, campaign_id,
                 ad_group_id, state, bid, budget, fingerprint, raw, present,
                 first_seen_at, last_seen_at)
              VALUES %s
              ON CONFLICT (profile_id, ad_channel, entity_type, entity_id)
              DO UPDATE SET
                campaign_id = EXCLUDED.campaign_id,
                ad_group_id = EXCLUDED.ad_group_id,
                state = EXCLUDED.state, bid = EXCLUDED.bid,
                budget = EXCLUDED.budget,
                fingerprint = EXCLUDED.fingerprint, raw = EXCLUDED.raw,
                present = EXCLUDED.present, last_seen_at = now()
            """
            cur_template = ("(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, "
                            "%s::jsonb, %s, now(), now())")
            execute_values(cur, cur_sql, current_rows, template=cur_template)
    conn.commit()
    return len(current_rows)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "poll"
    conn = connect()
    if mode == "baseline":
        n = init_baseline(conn)
        print("[baseline] current 实体行数: %d" % n)
    elif mode == "poll":
        s = poll_once(conn)
        print("[poll] pulled=%(pulled)d created=%(created)d restored=%(restored)d "
              "changed=%(changed)d removed=%(removed)d errors=%(errors)d" % s)
    else:
        print("[ERROR] 未知模式 %s（支持 baseline / poll）" % mode)
        return 1
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
