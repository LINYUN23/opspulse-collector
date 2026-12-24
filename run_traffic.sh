#!/bin/bash
# 流量采集 + 同步 RDS 包装脚本
# 用法: run_traffic.sh <回刷天数>
set -o pipefail
cd /opt/opspulse/collector || exit 1

DAYS="${1:-7}"
LOG=/opt/opspulse/logs/collect-traffic.log
SLOG=/opt/opspulse/logs/sync-traffic.log

echo "===== $(date '+%F %T') run_traffic days=${DAYS} =====" >> "$LOG"
python3 collectors_traffic.py "$DAYS" >> "$LOG" 2>&1
RC=$?
if [ $RC -eq 0 ]; then
  timeout 600 python3 sync_traffic.py >> "$SLOG" 2>&1
else
  echo "[WRAPPER] collectors_traffic 退出码 $RC，跳过同步" >> "$LOG"
fi
exit $RC
