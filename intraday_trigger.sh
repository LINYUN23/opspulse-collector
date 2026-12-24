#!/usr/bin/env bash
# R9 日内 Intraday Pacing 每15分钟触发：调用本机 rankpulse-api 内部端点
# crontab: 7,22,37,52 * * * * /opt/opspulse/collector/intraday_trigger.sh
set -uo pipefail

COLLECTOR_DIR=/opt/opspulse/collector
LOG=/opt/opspulse/logs/intraday-trigger.log

# 只提取触发 token，不 source 整个 .env（长 token 未加引号会产生解析噪音）
TOKEN="$(grep -E '^SP_TRIGGER_TOKEN=' "$COLLECTOR_DIR/.env" | head -1 | cut -d= -f2-)"

echo "===== $(date '+%F %T') =====" >> "$LOG"
SP_TRIGGER_TOKEN="$TOKEN" /usr/bin/python3 - >> "$LOG" 2>&1 <<'PY'
import os, urllib.request, urllib.error
token = os.environ.get("SP_TRIGGER_TOKEN", "")
req = urllib.request.Request(
    "http://127.0.0.1:8080/sp/internal/intraday-trigger",
    data=b"{}",
    headers={
        "Content-Type": "application/json",
        "Authorization": "Bearer " + token,
    },
)
try:
    with urllib.request.urlopen(req, timeout=120) as resp:
        print(resp.read().decode())
except urllib.error.HTTPError as e:
    print("HTTP %s: %s" % (e.code, e.read().decode()))
except Exception as e:
    print("ERROR: %s" % e)
PY
