#!/bin/bash
# 每日增量兜底入口（cron / 手动）：ETL -> 质量校验；任一步失败以非 0 退出。
# 用法: run_daily.sh [YYYY-MM-DD] [--refresh-dims]
# DolphinScheduler 的两个节点使用 scripts/wf_run_incr.sh + scripts/run_quality.sh；
# 本脚本用于没有调度器时的一键复现，也保留给 cron。
set -u
APP_DIR="${DW_APP_DIR:-$HOME/bigdata}"
LOG_DIR="${DW_LOG_DIR:-$HOME/bigdata/logs}"
mkdir -p "$LOG_DIR"
DAY=$(date +%Y%m%d)
LOG="$LOG_DIR/etl_$DAY.log"

cd "$APP_DIR" || exit 1
source "$HOME/sparkenv/bin/activate" || exit 1

rc=0
{
  echo "=============================================="
  echo "[$(date '+%F %T')] 开始执行增量 ETL"
  python jobs/etl_incr.py "$@"
  rc=$?
  echo "[$(date '+%F %T')] 增量 ETL 结束，返回码 $rc"
  if [ "$rc" -eq 0 ]; then
    echo "[$(date '+%F %T')] 开始数据质量校验"
    python jobs/check_quality.py
    rc=$?
    echo "[$(date '+%F %T')] 质量校验结束，返回码 $rc"
  else
    echo "[$(date '+%F %T')] 增量 ETL 失败，跳过质量校验"
  fi
} >> "$LOG" 2>&1

# 只保留最近 14 天日志
find "$LOG_DIR" -name 'etl_*.log' -mtime +14 -delete 2>/dev/null
exit "$rc"
