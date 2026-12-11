#!/bin/bash
# Этап 15: топики + ACL для compose-профиля `security`.
#
# Запускать ОДИН РАЗ (состояние — в кластере), когда все три брокера
# подняты и healthy:
#
#   docker compose --profile security exec kafka-secure-1 /opt/kafka/init-kafka.sh
#
# Создаёт:
#   * топики orders.events, payments.events — RF=3, min.insync.replicas=2;
#   * МИНИМАЛЬНЫЕ ACL:
#       orders-producer:   Write,Describe  orders.events
#       orders-consumer:   Read,Describe   orders.events + Read,Write своей группы
#       payments-consumer: Read,Describe   payments.events + Read,Write своей группы
#       (intruder не получает НИЧЕГО — у него валидные credentials,
#        но ноль ACL: любой доступ будет отклонён)
#   * ACL на __consumer_offsets для consumer-принципалов (commit offsets).
set -euo pipefail

# BOOTSTRAP — INTERNAL listener (9094) внутри docker-сети: advertised
# INTERNAL://kafka-1:9094 резолвится из любого контейнера сети.
# (EXTERNAL-порты 9092/1909x — только для клиентов на хосте: их advertised
#  localhost:1909x из контейнера недоступен.)
BOOTSTRAP="kafka-1:9094"   # INTERNAL listener (SASL_SSL) внутри docker-сети
ADMIN_CONFIG="/tmp/admin-secure.properties"
KAFKA_BIN="/opt/kafka/bin"

cat > "$ADMIN_CONFIG" <<EOF
bootstrap.servers=$BOOTSTRAP
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-pass";
ssl.truststore.location=/etc/kafka/tls/truststore.p12
ssl.truststore.password=changeit
ssl.truststore.type=PKCS12
ssl.endpoint.identification.algorithm=https
EOF

echo "1/3: топики (RF=3, min.insync.replicas=2)"
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" \
  --create --topic orders.events --partitions 3 --replication-factor 3 --config min.insync.replicas=2 || true
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" \
  --create --topic payments.events --partitions 3 --replication-factor 3 --config min.insync.replicas=2 || true

echo "2/3: ACL — producer (только свой топик)"
acl() { "$KAFKA_BIN/kafka-acls.sh" --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" --add "$@"; }
acl --topic orders.events --operation Write   --allow-principal User:orders-producer
acl --topic orders.events --operation Describe --allow-principal User:orders-producer

echo "3/3: ACL — consumer'ы (свой топик + своя группа + offsets)"
acl --topic orders.events --operation Read     --allow-principal User:orders-consumer
acl --topic orders.events --operation Describe --allow-principal User:orders-consumer
acl --group orders-consumer-group --operation Read  --allow-principal User:orders-consumer
acl --group orders-consumer-group --operation Write --allow-principal User:orders-consumer

acl --topic payments.events --operation Read     --allow-principal User:payments-consumer
acl --topic payments.events --operation Describe --allow-principal User:payments-consumer
acl --group payments-consumer-group --operation Read  --allow-principal User:payments-consumer
acl --group payments-consumer-group --operation Write --allow-principal User:payments-consumer

# commit/poll offsets: __consumer_offsets
acl --topic __consumer_offsets --operation Read  --allow-principal User:orders-consumer
acl --topic __consumer_offsets --operation Write --allow-principal User:orders-consumer
acl --topic __consumer_offsets --operation Read  --allow-principal User:payments-consumer
acl --topic __consumer_offsets --operation Write --allow-principal User:payments-consumer

echo ""
echo "Готово. Топики:"
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" --list
echo "ACL (кратко):"
"$KAFKA_BIN/kafka-acls.sh" --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" --list || true
rm -f "$ADMIN_CONFIG"
