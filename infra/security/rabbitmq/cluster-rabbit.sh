#!/bin/bash
# Этап 15: формирование кластера RabbitMQ (rmq-2 и rmq-3 вступают в rmq-1).
#
# Запускать на узлах-участниках (НЕ на лидере rmq-1) после
# `docker compose --profile security up -d`, когда все узлы healthy:
#
#   docker compose --profile security exec rabbitmq-secure-2 /opt/rabbitmq/cluster-rabbit.sh
#   docker compose --profile security exec rabbitmq-secure-3 /opt/rabbitmq/cluster-rabbit.sh
#
# При последующих up/down (volume /var/lib/rabbitmq сохранён, hostname
# фиксирован) узлы восстанавливают кластер АВТОМАТИЧЕСКИ — этот скрипт
# нужен только при ПЕРВОМ запуске.
set -e

LEADER="${RABBITMQ_CLUSTER_LEADER:-rabbit@rmq-1}"
echo "Вступаю в кластер: $(hostname) -> $LEADER"
rabbitmqctl stop_app
rabbitmqctl join_cluster --ram "$LEADER"
rabbitmqctl start_app
echo "Кластер:"
rabbitmqctl cluster_status
