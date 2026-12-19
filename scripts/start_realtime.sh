#!/usr/bin/env bash
# 实时链路冷启动/重启脚本（幂等）
# 场景：VM 重启后 Flink/BI 没自启、或部分作业挂了；保留已有 topic / MySQL 数据，只补齐缺失服务与作业。
# 用法：bash scripts/start_realtime.sh
# 注意：本脚本不删除 topic、不清表、不做从零重建；从零重建见 stream/README.md 的“全量重建”步骤。
set -u

REPO="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO" || exit 1

FLINK="${HOME}/flink-1.20.6/bin"
PY="${HOME}/sparkenv/bin/python"
KAFKA="docker exec kafka /opt/kafka/bin"
BI_HEALTH="http://127.0.0.1:8501/_stcore/health"
BI_STREAMLIT="/home/data/bi_env/bin/streamlit"
MYSQL="docker exec mysql8 mysql -uroot -p123456 -N -e"

log() { echo "[start_realtime] $*"; }
fail() { echo "[start_realtime] ERROR: $*" >&2; exit 1; }

flink_alive() { curl -sf "http://127.0.0.1:8081/overview" >/dev/null 2>&1; }
# 用 REST /jobs/overview 判断，避免 flink list 的“Waiting for response”/管道提前退出等干扰
job_running() {
  curl -sf "http://127.0.0.1:8081/jobs/overview" 2>/dev/null \
    | "$PY" -c 'import json,sys
pat=sys.argv[1]
try: data=json.load(sys.stdin)
except Exception: print("False"); raise SystemExit(0)
jobs=data.get("jobs",[]) if isinstance(data,dict) else data
print("True" if any(pat in (j.get("name") or "") and j.get("state") in ("RUNNING","RESTARTING","CREATED") for j in jobs) else "False")' "$1" \
    | grep -qx True
}
bi_alive() { [ "$(curl -s -o /dev/null -w '%{http_code}' "$BI_HEALTH" 2>/dev/null)" = "200" ]; }

wait_until() {
  local desc="$1"; shift
  local deadline=$((SECONDS + ${WAIT_SECONDS:-180}))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if eval "$@"; then return 0; fi
    sleep 5
  done
  echo "[start_realtime] timeout waiting: $desc" >&2
  return 1
}

topic_offset() {
  docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null \
    | awk -F: 'END{print $NF}' | tr -d '[:space:]'
}

mysql_scalar() {
  $MYSQL "$1" 2>/dev/null | tr -d '[:space:]'
}

start_cluster() {
  if flink_alive; then
    log "Flink 集群已在运行"
    return 0
  fi
  log "启动 Flink 集群..."
  "$FLINK/start-cluster.sh" >/tmp/start_flink.log 2>&1 || true
  wait_until "Flink REST 8081" "flink_alive" || { tail -n 20 /tmp/start_flink.log; fail "Flink 启动失败"; }
  log "Flink 集群已启动"
}

start_job() {
  local pattern="$1" sql="$2"
  if job_running "$pattern"; then
    log "跳过已运行作业: $pattern"
    return 0
  fi
  log "提交作业: $sql（匹配 $pattern）"
  timeout 40s "$FLINK/sql-client.sh" -f "$sql" > "/tmp/start_$(basename "$sql" .sql).log" 2>&1 || true
  WAIT_SECONDS=90 wait_until "作业出现: $pattern" "job_running '$pattern'" || {
    tail -n 15 "/tmp/start_$(basename "$sql" .sql).log"
    fail "作业提交后未 RUNNING: $pattern"
  }
  log "作业已 RUNNING: $pattern"
}

start_bi() {
  if bi_alive; then
    log "BI 已在运行"
    return 0
  fi
  log "启动 BI（Streamlit :8501）..."
  nohup "$BI_STREAMLIT" run stream/interactive_bi.py \
    --server.port 8501 --server.address 0.0.0.0 --server.headless true \
    --browser.gatherUsageStats false \
    --theme.primaryColor "#3C8C8C" --theme.backgroundColor "#F4F8F8" \
    --theme.secondaryBackgroundColor "#FFFFFF" --theme.textColor "#1F4E4E" \
    >/tmp/interactive_bi.log 2>&1 &
  echo $! >/tmp/interactive_bi.pid
  WAIT_SECONDS=60 wait_until "BI 健康检查" "bi_alive" || { tail -n 20 /tmp/interactive_bi.log; fail "BI 启动失败"; }
  log "BI 已启动"
}

log "=== 1/4 Flink 集群 ==="
start_cluster

log "=== 2/4 维表 CDC + 业务 CDC ==="
start_job "rt_dims_cdc" "stream/dim_cdc.sql"
WAIT_SECONDS=180 wait_until "dim topic 快照（20000/200/6）" \
  "[ \"$(topic_offset dim_users_cdc)\" -ge 20000 ] && [ \"$(topic_offset dim_products_cdc)\" -ge 200 ] && [ \"$(topic_offset dim_region_cdc)\" -ge 6 ]" \
  || fail "维表 topic 未就绪"

start_job "kafka_sink" "stream/cdc_kafka.sql"
start_job "kafka_items_sink" "stream/cdc_order_items.sql"
WAIT_SECONDS=180 wait_until "ODS topic（100000/200008）" \
  "[ \"$(topic_offset ods_orders_cdc)\" -ge 100000 ] && [ \"$(topic_offset ods_order_items_cdc)\" -ge 200008 ]" \
  || fail "ODS topic 未就绪"

log "=== 3/4 DWD / DWS-ADS / 事件窗口 ==="
start_job "dwd_mysql_sink" "stream/dwd_order_detail.sql"
WAIT_SECONDS=240 wait_until "DWD 表 120,322 行" \
  "[ \"$(mysql_scalar 'SELECT COUNT(*) FROM rt_dw.dwd_order_detail')\" -ge 120322 ]" \
  || fail "DWD 表未达到 120,322 行（如需从零重建，请先按 stream/README.md 清 topic/表）"

start_job "ads_mysql_sink" "stream/dws_ads_daily_gmv.sql"
start_job "window_mysql_sink" "stream/dws_daily_gmv_window.sql"
WAIT_SECONDS=180 wait_until "ADS/窗口 90 行" \
  "[ \"$(mysql_scalar 'SELECT COUNT(*) FROM rt_dw.ads_daily_gmv')\" -ge 90 ] && [ \"$(mysql_scalar 'SELECT COUNT(*) FROM rt_dw.dws_daily_gmv_window')\" -ge 90 ]" \
  || {
    log "窗口可能缺少收卷哨兵，补发 2026-07-15 0 元哨兵..."
    "$PY" stream/event_time_flush.py | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server localhost:9092 --topic dwd_order_detail \
      --property parse.key=true --property 'key.separator=|' >/tmp/start_sentinel.log 2>&1 || true
    WAIT_SECONDS=120 wait_until "窗口 90 行（哨兵后）" \
      "[ \"$(mysql_scalar 'SELECT COUNT(*) FROM rt_dw.dws_daily_gmv_window')\" -ge 90 ]" \
      || fail "窗口/ADS 未达到 90 行"
  }

log "=== 4/4 BI + 质量门 ==="
start_bi

log "最终检查："
RUNNING_COUNT=$(curl -sf "http://127.0.0.1:8081/jobs/overview" 2>/dev/null | "$PY" -c 'import json,sys
try: d=json.load(sys.stdin)
except Exception: print(0); raise SystemExit(0)
print(sum(1 for j in d.get("jobs",[]) if j.get("state")=="RUNNING"))' 2>/dev/null || echo 0)
echo "  RUNNING 作业数: ${RUNNING_COUNT}"
if [ "${RUNNING_COUNT:-0}" -lt 6 ]; then
  fail "RUNNING 作业数不足 6（实际 ${RUNNING_COUNT:-0}），请检查 /tmp/start_*.log 与 Flink Web UI"
fi
echo "  DWD/ADS/窗口: $(mysql_scalar 'SELECT CONCAT((SELECT COUNT(*) FROM rt_dw.dwd_order_detail),"/",(SELECT COUNT(*) FROM rt_dw.ads_daily_gmv),"/",(SELECT COUNT(*) FROM rt_dw.dws_daily_gmv_window))')"
"$PY" scripts/realtime_quality_gate.py | tail -n 3
