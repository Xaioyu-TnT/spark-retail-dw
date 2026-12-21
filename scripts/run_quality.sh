#!/bin/bash
# DolphinScheduler 的 check_quality 节点入口：5 条质量断言，失败退出码非 0。
set -u
APP_DIR="${DW_APP_DIR:-$HOME/bigdata}"
cd "$APP_DIR" || exit 2
source "$HOME/sparkenv/bin/activate" || exit 2
exec python jobs/check_quality.py
