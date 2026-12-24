#!/usr/bin/env bash
set -euo pipefail

PG_BIN=/usr/lib/postgresql/16/bin
DATA_DIR=/tmp/pgtest

if [[ -L "$DATA_DIR" ]]; then
    echo "拒绝使用符号链接 $DATA_DIR" >&2
    exit 1
fi
if [[ ! -f "$DATA_DIR/postmaster.pid" ]]; then
    echo "隔离实例未运行"
    exit 0
fi

pg_ctl_cmd=(runuser -u postgres -- "$PG_BIN/pg_ctl" -D "$DATA_DIR")
if "${pg_ctl_cmd[@]}" status; then
    "${pg_ctl_cmd[@]}" -w stop
    echo "隔离实例已停止，数据保留在 $DATA_DIR"
else
    status=$?
    # pg_ctl status 返回 3 表示实例未运行。
    if [[ "$status" != 3 ]]; then
        exit "$status"
    fi
fi
