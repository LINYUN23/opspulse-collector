#!/bin/bash
# Finance 自动引擎 → gross_monthly_rows（常态写库，全列覆盖）
# Date Range 手动报表不再自动写库；需要校验/修正时手动跑 run_settlement_sync.sh。
set -euo pipefail
API_DIR=/srv/rankpulse-api

echo "[$(date '+%F %T')] === Finance 引擎重算 gross ==="
cd "$API_DIR"
set -a
# shellcheck disable=SC1091
source /etc/rankpulse-api.env
set +a
/usr/bin/node scripts/sync-gross-finance.js --all
echo "[$(date '+%F %T')] === Finance 重算完成 ==="
