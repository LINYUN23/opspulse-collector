#!/bin/bash
for m in 2026-01 2026-03 2026-04 2026-05 2026-06 2026-07 2026-08 2026-09; do
  echo "### $m 开始 $(date '+%T')"
  if bash /opt/opspulse/collector/run_settlement_sync.sh $m; then echo "### $m OK"; else echo "### $m FAIL"; fi
done
echo '### 全部结束'
