#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OpsPulse 广告实体快照采集器（每日一次，美西日切后）
按 ad_channels.ENTITY_SPECS 遍历 SP/SD/SB 全部实体 list 端点，
落 JSONL 供 sync_ads_entities.py 入 RDS（ops_ads_entities，含 ad_channel）。

profile 列表从环境变量 STREAM_PROFILE_ID 读取，支持逗号分隔多 profile。
复用 collectors_ads.py 的 get_token / ads_request。
落盘：data/ads_entities/<YYYYMMDD>/<entity_type>-<channel>-<ts>.jsonl
"""
import datetime
import json
import os
import sys
import time

import collectors_ads as cads
import ad_channels

DATA_ROOT = "/opt/opspulse/data"


def load_profiles():
    raw = cads.load_env().get("STREAM_PROFILE_ID", "")
    return [x.strip() for x in str(raw).split(",") if x.strip()]


def _append(channel, entity_type, rows, profile_id, fetch_date):
    if not rows:
        return None, 0
    d = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d")
    sub = os.path.join(DATA_ROOT, "ads_entities", d)
    os.makedirs(sub, exist_ok=True)
    path = os.path.join(sub, "%s-%s-%s.jsonl" % (entity_type, channel, int(time.time())))
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            rec = {"profile_id": profile_id, "fetch_date": fetch_date,
                   "entity_type": entity_type, "ad_channel": channel, "row": r}
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return path, len(rows)


def run():
    cads._ENV = cads.load_env()
    for key in ("OPS_LWA_CLIENT_ID", "OPS_LWA_CLIENT_SECRET", "OPS_LWA_REFRESH_TOKEN"):
        if not cads._ENV.get(key):
            print("[ERROR] .env 缺少 %s" % key)
            return 1

    profiles = load_profiles()
    if not profiles:
        print("[ERROR] STREAM_PROFILE_ID 未配置")
        return 1

    fetch_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    grand = 0
    for profile_id in profiles:
        print("[INFO] profile %s 开始实体快照" % profile_id)
        for channel in ad_channels.ALL_CHANNELS:
            for spec in ad_channels.ENTITY_SPECS[channel]:
                entity_type = spec["entity_type"]
                try:
                    if channel == "SP" and entity_type == "target":
                        # AUTO 的 THEME 定向只在统一 API 可见，旧 /sp/targets/list 拉不到
                        rows = ad_channels.pull_unified_targets(cads.ads_request, profile_id)
                    else:
                        rows = ad_channels.pull_entities(cads.ads_request, spec, profile_id)
                    p, n = _append(channel, entity_type, rows, profile_id, fetch_date)
                    grand += n
                    print("[OK] %s %s %s rows=%d" % (channel, entity_type, profile_id, n))
                except Exception as e:
                    # 单端点失败不影响其它 channel/实体
                    print("[WARN] %s %s %s 失败跳过: %s"
                          % (channel, entity_type, profile_id, e))
    print("[SUMMARY] entities total rows=%d" % grand)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(run())
    except Exception:
        import traceback
        traceback.print_exc()
        sys.exit(0)
