#!/usr/bin/env bash
# Этап 15: self-signed сертификаты для compose-профиля `security`.
#
# Генерирует в infra/security/certs:
#   ca.crt         — сертификат CA («MQ Study Security CA», 10 лет)
#   ca.key         — ключ CA (НИКОГДА не коммитить, не передавать клиентам)
#   server.crt     — серверный сертификат (SAN: localhost, rmq-1..3, kafka-1..3)
#   server.key     — серверный ключ
#   server.p12     — PKCS12 (ключ + сертификат + CA) — keystore для Kafka
#   truststore.p12 — PKCS12 только с CA — truststore для клиентов
#
# Использование:
#   bash infra/security/certs/generate-certificates.sh
#   STORE_PASSWORD=secret bash infra/security/certs/generate-certificates.sh
#
# Внимание: это УЧЕБНЫЕ самоподписанные сертификаты. Для продакшена —
# внешний CA (Let's Encrypt, cert-manager, Vault), ротация, mTLS.
set -euo pipefail
cd "$(dirname "$0")"

STORE_PASSWORD="${STORE_PASSWORD:-changeit}"

command -v openssl >/dev/null 2>&1 || {
  echo "ОШИБКА: нужен openssl (apt install openssl / brew install openssl)" >&2
  exit 1
}

echo "1/5: CA (MQ Study Security CA, 3650 дней)"
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 3650 \
  -subj "/CN=MQ Study Security CA" \
  -addext "basicConstraints=critical,CA:TRUE" 2>/dev/null

echo "2/5: серверный CSR (CN=MQ Study Server)"
openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr \
  -subj "/CN=MQ Study Server" 2>/dev/null

echo "3/5: серверный сертификат (SAN: localhost, rmq-1..3, kafka-1..3)"
cat > san.cnf <<'EOF'
subjectAltName=DNS:localhost,DNS:rmq-1,DNS:rmq-2,DNS:rmq-3,DNS:kafka-1,DNS:kafka-2,DNS:kafka-3,IP:127.0.0.1
extendedKeyUsage=serverAuth,clientAuth
EOF
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 3650 -extfile san.cnf 2>/dev/null
rm -f san.cnf

echo "4/5: PKCS12 keystore (Kafka) и truststore (клиенты)"
openssl pkcs12 -export -out server.p12 -inkey server.key -in server.crt \
  -certfile ca.crt -name server -passout pass:"$STORE_PASSWORD"
openssl pkcs12 -export -out truststore.p12 -in ca.crt -nokeys \
  -name ca -passout pass:"$STORE_PASSWORD"
rm -f server.csr

echo "5/5: готово"
ls -l ca.crt ca.key server.crt server.key server.p12 truststore.p12
echo ""
echo "Проверка: openssl x509 -in server.crt -noout -text | grep -A1 'Subject Alternative Name'"
echo "Пароль хранилищ: $STORE_PASSWORD (для client.properties и SecureKafkaCluster)"
