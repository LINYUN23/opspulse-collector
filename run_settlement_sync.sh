#!/bin/bash
# 交易明细报表 → gross_monthly_rows（取代 build_gross_monthly.py 的 Finance 口径）
# 用法：run_settlement_sync.sh [YYYY-MM]；不带月份则取最近完整月（上一个月）
set -euo pipefail

COLLECTOR=/opt/opspulse/collector
API_DIR=/srv/rankpulse-api
DATA_DIR=/opt/opspulse/data/settlement

MONTH="${1:-}"
if [ -z "$MONTH" ]; then
  MONTH=$(date -u -d 'last month' +%Y-%m)
fi
if ! echo "$MONTH" | grep -Eq '^[0-9]{4}-[0-9]{2}$'; then
  echo "月份格式应为 YYYY-MM：$MONTH" >&2
  exit 2
fi
CSV="$DATA_DIR/$MONTH.csv"

echo "[$(date '+%F %T')] === 同步 $MONTH ==="
python3 "$COLLECTOR/pull_settlement_csv.py" "$MONTH"

cd "$API_DIR"
set -a
# shellcheck disable=SC1091
source /etc/rankpulse-api.env
set +a
/usr/bin/node scripts/sync-gross-settlement.js --csv="$CSV" --month="$MONTH" --store=1 --user=1
echo "[$(date '+%F %T')] === 完成 $MONTH ==="
