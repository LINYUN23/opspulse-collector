#!/usr/bin/env bash
set -euo pipefail

PG_BIN=/usr/lib/postgresql/16/bin
DATA_DIR=/tmp/pgtest
PORT=55432
DBNAME=execiso
MIGRATION_71=${MIGRATION_71:-}
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
FIXTURE="$SCRIPT_DIR/fixtures/pre71_schema.sql"

if [[ -n "$MIGRATION_71" && ( ! -f "$MIGRATION_71" || ! -r "$MIGRATION_71" ) ]]; then
    echo "无法读取 MIGRATION_71 文件 $MIGRATION_71" >&2
    exit 1
fi

as_postgres() {
    local program=$1
    shift
    runuser -u postgres -- "$PG_BIN/$program" "$@"
}

if [[ -L "$DATA_DIR" ]]; then
    echo "拒绝使用符号链接 $DATA_DIR" >&2
    exit 1
fi
if [[ ! -f "$DATA_DIR/PG_VERSION" ]]; then
    mkdir -p "$DATA_DIR"
    chown postgres "$DATA_DIR"
    as_postgres initdb -D "$DATA_DIR" -A trust --no-locale -U postgres
fi

connection=(-h localhost -p "$PORT" -U postgres)
if ! as_postgres pg_isready "${connection[@]}" -d postgres -q; then
    as_postgres pg_ctl -D "$DATA_DIR" -l "$DATA_DIR/server.log" \
        -o "-p $PORT -c listen_addresses=localhost -c fsync=off" -w start
    as_postgres pg_isready "${connection[@]}" -d postgres
fi

sql() {
    as_postgres psql -X -v ON_ERROR_STOP=1 "${connection[@]}" "$@"
}

# 端口可能被其他实例占用，在建库或重建表之前核对数据目录。
if [[ "$(sql -d postgres -Atc 'SHOW data_directory')" != "$DATA_DIR" ]]; then
    echo "localhost:$PORT 对应的实例不是 ${DATA_DIR}，停止操作" >&2
    exit 1
fi
exists=$(sql -d postgres -Atc "SELECT 1 FROM pg_database WHERE datname = '$DBNAME'")
if [[ "$exists" != 1 ]]; then
    as_postgres createdb "${connection[@]}" "$DBNAME"
fi

# 由调用方打开 SQL 文件，postgres 无需访问项目所在的用户目录。
sql -d "$DBNAME" --single-transaction -f - < "$FIXTURE"
if [[ -n "$MIGRATION_71" ]]; then
    for pass in 1 2; do
        echo "执行 71 迁移（第 $pass 次）"
        sql -d "$DBNAME" -c 'SET search_path TO public' -f - < "$MIGRATION_71"
    done
else
    echo "未设置 MIGRATION_71，跳过迁移，仅加载 pre-71 结构。"
fi

echo "隔离实例 $DATA_DIR 和数据库 $DBNAME 已就绪（localhost:${PORT}）"
echo "$PG_BIN/psql -h localhost -p $PORT -U postgres -d $DBNAME"
