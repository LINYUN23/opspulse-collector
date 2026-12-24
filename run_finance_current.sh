#!/bin/bash
# 只重算站点本地当前月（高频轻量，配合每天两次全量校准）
set -euo pipefail
API_DIR=/srv/rankpulse-api
MONTH=$(TZ=America/Los_Angeles date +%Y-%m)
cd "$API_DIR"
set -a
# shellcheck disable=SC1091
source /etc/rankpulse-api.env
set +a
/usr/bin/node scripts/sync-gross-finance.js --month="$MONTH"
