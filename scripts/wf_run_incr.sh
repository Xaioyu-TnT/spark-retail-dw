#!/bin/bash
# DolphinScheduler 的 run_incr 节点入口：只跑增量 ETL；失败以非 0 退出。
# 用法: wf_run_incr.sh [YYYY-MM-DD] [--refresh-dims]
set -u
APP_DIR="${DW_APP_DIR:-$HOME/bigdata}"
cd "$APP_DIR" || exit 2
source "$HOME/sparkenv/bin/activate" || exit 2
exec python jobs/etl_incr.py "$@"
