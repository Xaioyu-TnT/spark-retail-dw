#!/bin/bash
# 备份 MySQL 中离线/实时数据库到宿主机（默认只备份 dw_ads）。
# 用法: MYSQL_DATABASES="demo_db dw_ads rt_dw" bash scripts/backup_mysql.sh
# 说明：这是本地演示级备份，不替代生产备份、binlog 归档、恢复演练和监控。
set -euo pipefail
BACKUP_DIR="${BACKUP_DIR:-$HOME/bigdata/backups}"
CONTAINER="${MYSQL_CONTAINER:-mysql8}"
PASSWORD="${MYSQL_ROOT_PASSWORD:-123456}"
DATABASES="${MYSQL_DATABASES:-dw_ads}"
STAMP=$(date +%Y%m%d-%H%M%S)
mkdir -p "$BACKUP_DIR"
OUT="$BACKUP_DIR/mysql-$STAMP.sql"
docker exec -e MYSQL_PWD="$PASSWORD" "$CONTAINER" \
  mysqldump -uroot --single-transaction --routines --events --databases $DATABASES > "$OUT"
find "$BACKUP_DIR" -name 'mysql-*.sql' -mtime +14 -delete 2>/dev/null || true
echo "[backup] $OUT"
