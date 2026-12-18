#!/usr/bin/env bash
# 可选：用自签证书以 HTTPS 启动 FastAPI（默认不开；仅本地/内网验证用）。
#
# 用法：
#   export TEXT2SQL_API_KEY='your-secret'
#   bash run_https.sh
#   curl -k https://127.0.0.1:8443/health
#
# 可覆盖：HTTPS_HOST（默认 127.0.0.1）、HTTPS_PORT（默认 8443）、
#         SSL_CERTFILE / SSL_KEYFILE、PYTHON_BIN（默认 python3）。
set -euo pipefail
cd "$(dirname "$0")"

HTTPS_HOST="${HTTPS_HOST:-127.0.0.1}"
HTTPS_PORT="${HTTPS_PORT:-8443}"
CERT_FILE="${SSL_CERTFILE:-certs/localhost.crt}"
KEY_FILE="${SSL_KEYFILE:-certs/localhost.key}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [[ ! -f "$CERT_FILE" || ! -f "$KEY_FILE" ]]; then
  bash ./gen_selfsigned_cert.sh
fi

if ! command -v "$PYTHON_BIN" >/dev/null 2>&1 && [[ ! -x "$PYTHON_BIN" ]]; then
  echo "找不到 Python 解释器：$PYTHON_BIN（可用 PYTHON_BIN=/path/to/python 指定）" >&2
  exit 1
fi

echo "HTTPS 启动：https://$HTTPS_HOST:$HTTPS_PORT （自签证书，curl 需加 -k）"
exec "$PYTHON_BIN" -m uvicorn app:app \
  --host "$HTTPS_HOST" --port "$HTTPS_PORT" \
  --ssl-keyfile "$KEY_FILE" --ssl-certfile "$CERT_FILE"
