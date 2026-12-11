#!/bin/bash
# Этап 15: настройка безопасности и топологии безопасного RabbitMQ.
#
# Запускать ОДИН РАЗ на узле rmq-1 (состояние реплицируется кластером),
# ПОСЛЕ формирования кластера (cluster-rabbit.sh):
#
#   docker compose --profile security exec rabbitmq-secure-1 /opt/rabbitmq/init-rabbit.sh
#
# Делает:
#   1. удаляет гостя (guest) — «анонимный» доступ (guest/guest) исчезает;
#   2. создаёт per-service vhost'ы: orders, payments;
#   3. создаёт per-service пользователей (по одному на роль);
#   4. выставляет МИНИМАЛЬНЫЕ permissions (configure/write/read —
#      regexp'ы на exchange/queue внутри своего vhost'а);
#   5. создаёт топологию: orders.events.q — QUORUM QUEUE (реплика на
#      каждом узле), payments.events.q — classic queue.
set -euo pipefail

ADMIN_USER="${RABBITMQ_DEFAULT_USER:-bootstrap-admin}"
ADMIN_PASS="${RABBITMQ_DEFAULT_PASS:-bootstrap-pass}"

echo "1/5: удаление гостя (анонимный доступ запрещён)"
rabbitmqctl delete_user guest 2>/dev/null || true

echo "2/5: vhost'ы (orders, payments)"
rabbitmqctl add_vhost orders
rabbitmqctl add_vhost payments

echo "3/5: per-service пользователи"
rabbitmqctl add_user order-producer  order-producer-pass
rabbitmqctl add_user order-consumer  order-consumer-pass
rabbitmqctl add_user payment-consumer payment-consumer-pass
rabbitmqctl add_user intruder intruder-pass
rabbitmqctl set_user_tags "$ADMIN_USER" administrator

echo "4/5: минимальные permissions (configure | write | read)"
# order-producer: пишет только в СВОЙ exchange, читать не может
rabbitmqctl set_permissions -p orders order-producer '^orders\.exchange$' '^orders\.exchange$' '^$'
# order-consumer: читает только СВОЮ очередь, писать не может
rabbitmqctl set_permissions -p orders order-consumer '^$' '^$' '^orders\.events\.q$'
# intruder: валидный пользователь, но НОЛЬ прав (демонстрация отказа)
rabbitmqctl set_permissions -p orders intruder '^$' '^$' '^$'
# payment-consumer: читает только свою очередь в чужом для остальных vhost'е
rabbitmqctl set_permissions -p payments payment-consumer '^$' '^$' '^payments\.events\.q$'

echo "5/5: топология (orders.events.q — QUORUM, реплики на всех 3 узлах)"
rabbitmqctl add_exchange -p orders orders.exchange topic durable
rabbitmqctl add_exchange -p payments payments.exchange topic durable
rabbitmqctl declare_queue -p orders orders.events.q \
  --arguments='x-queue-type=quorum,x-quorum-initial-group-size=3'
rabbitmqctl declare_queue -p payments payments.events.q
rabbitmqctl bind_queue -p orders orders.events.q orders.exchange order.created
rabbitmqctl bind_queue -p payments payments.events.q payments.exchange payment.completed

echo ""
echo "Готово."
echo "  vhosts:     orders, payments"
echo "  пользователи: order-producer, order-consumer, payment-consumer, intruder (+ $ADMIN_USER)"
echo "  очереди:    orders.events.q (quorum), payments.events.q (classic)"
rabbitmqctl list_users
rabbitmqctl list_permissions -p orders
rabbitmqctl list_queues name type -p orders
