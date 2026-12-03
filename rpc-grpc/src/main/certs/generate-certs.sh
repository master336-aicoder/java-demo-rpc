#!/usr/bin/env bash
# 生成 gRPC TLS 演示证书：自签 CA + 服务端证书（含 SAN）+ 客户端证书。
# 用法: bash generate-certs.sh [输出目录，默认 /tmp/grpc-tls]
# 注意：演示用，私钥不要提交到仓库；生产应使用私有 CA 或公共 CA 签发的证书。
set -euo pipefail

OUT="${1:-/tmp/grpc-tls}"
mkdir -p "$OUT"
cd "$OUT"

echo "[1/6] 生成 CA 私钥与自签根证书"
openssl genrsa -out ca.key 2048 2>/dev/null
openssl req -x509 -new -nodes -key ca.key -sha256 -days 3650 \
  -out ca.crt -subj "/CN=Demo gRPC CA"

echo "[2/6] 生成服务端私钥与 CSR"
openssl genrsa -out server.key 2048 2>/dev/null
openssl req -new -key server.key -out server.csr -subj "/CN=localhost"

echo "[3/6] 用 CA 签发服务端证书（关键：SAN 必须包含客户端连接的域名/IP）"
cat > server.ext <<'EOF'
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EOF
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 3650 -sha256 -extfile server.ext 2>/dev/null

echo "[4/6] 生成客户端私钥与 CSR"
openssl genrsa -out client.key 2048 2>/dev/null
openssl req -new -key client.key -out client.csr -subj "/CN=demo-client"

echo "[5/6] 用 CA 签发客户端证书（mTLS 时才需要）"
cat > client.ext <<'EOF'
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EOF
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt -days 3650 -sha256 -extfile client.ext 2>/dev/null

echo "[6/6] 转换为 PKCS#8 私钥（Netty SSL 解析器要求）并校验证书链"
for k in server.key client.key; do
  openssl pkcs8 -topk8 -nocrypt -in "$k" -out "$k.pk8"
  mv "$k.pk8" "$k"
done
openssl verify -CAfile ca.crt server.crt
openssl verify -CAfile ca.crt client.crt

echo "TLS 证书已生成到: $OUT"
ls -1 "$OUT"
