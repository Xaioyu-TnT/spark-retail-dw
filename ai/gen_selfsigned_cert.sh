#!/usr/bin/env bash
# 生成本地/内网测试用的自签 HTTPS 证书（不要用于生产）。
# 默认输出到 ai/certs/localhost.crt 与 ai/certs/localhost.key，可用环境变量覆盖：
#   CERT_DIR / SSL_CERTFILE / SSL_KEYFILE / CERT_DAYS
set -euo pipefail
cd "$(dirname "$0")"

CERT_DIR="${CERT_DIR:-certs}"
CERT_FILE="${SSL_CERTFILE:-$CERT_DIR/localhost.crt}"
KEY_FILE="${SSL_KEYFILE:-$CERT_DIR/localhost.key}"
DAYS="${CERT_DAYS:-365}"

if [[ -f "$CERT_FILE" && -f "$KEY_FILE" ]]; then
  echo "已存在证书，未覆盖：$CERT_FILE / $KEY_FILE"
  echo "如需重签，请先删除这两个文件。"
  exit 0
fi

if ! command -v openssl >/dev/null 2>&1; then
  echo "未找到 openssl，请先安装（如 Ubuntu: sudo apt-get install openssl）" >&2
  exit 1
fi

mkdir -p "$(dirname "$CERT_FILE")" "$(dirname "$KEY_FILE")"
if ! openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days "$DAYS" \
  -keyout "$KEY_FILE" -out "$CERT_FILE" \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" >/dev/null 2>&1; then
  echo "生成证书失败：请确认 OpenSSL 版本 >= 1.1.1（需要 -addext 支持）" >&2
  exit 1
fi
chmod 600 "$KEY_FILE"

echo "已生成自签证书（有效期 ${DAYS} 天）："
echo "  证书：$CERT_FILE"
echo "  私钥：$KEY_FILE"
echo "仅用于本地/内网测试；curl 访问需加 -k，浏览器会提示证书不受信任。"
