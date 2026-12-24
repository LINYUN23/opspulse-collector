#!/bin/bash
# 60 天 SKU 流量回灌启动器（脱离 ssh 会话独立运行；采集完成后自动同步 60 天进 RDS）
cd /opt/opspulse/collector || exit 1
setsid nohup bash -c "python3 collectors_traffic.py 60 45 && timeout 600 python3 sync_traffic.py 60" >> /opt/opspulse/logs/collect-traffic-backfill.log 2>&1 < /dev/null &
echo "STARTED_PID=$!"
