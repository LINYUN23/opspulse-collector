#!/usr/bin/env bash
# 广告否词预筛触发：搜索词同步后调用本机 rankpulse-api 内部端点（带运行记录）
# crontab: sync_ads_searchterm.py 成功后执行本脚本
set -uo pipefail

COLLECTOR_DIR=/opt/opspulse/collector
LOG=/opt/opspulse/logs/negation-trigger.log

TOKEN="$(grep -E '^SP_TRIGGER_TOKEN=' "$COLLECTOR_DIR/.env" | head -1 | cut -d= -f2-)"

echo "===== $(date '+%F %T') =====" >> "$LOG"
SP_TRIGGER_TOKEN="$TOKEN" /usr/bin/python3 - >> "$LOG" 2>&1 <<'PY'
import os, urllib.request, urllib.error
token = os.environ.get("SP_TRIGGER_TOKEN", "")
req = urllib.request.Request(
    "http://127.0.0.1:8080/sp/internal/negation-trigger",
    data=b"{}",
    headers={
        "Content-Type": "Application/json".lower(),
        "Authorization": "Bearer " + token,
    },
)
try:
    with urllib.request.urlopen(req, timeout=300) as resp:
        print(resp.read().decode())
except urllib.error.HTTPError as e:
    print("HTTP %s: %s" % (e.code, e.read().decode()))
except Exception as e:
    print("ERROR: %s" % e)
PY
