#!/usr/bin/env bash
# Простой «Kafka UI» для локальной разработки (этап 5).
# Подглядывает в контейнер mq-study-kafka и показывает топики, партиции,
# offsets и consumer groups без установки клиентских утилит на хост.
#
# Использование:
#   infra/kafka/kafka-view.sh topics                 # список топиков
#   infra/kafka/kafka-view.sh partitions [topic]     # описание топика: партиции, leaders, ISR
#   infra/kafka/kafka-view.sh offsets [topic]        # last/first offset по партициям (через group)
#   infra/kafka/kafka-view.sh groups                 # список consumer groups
#   infra/kafka/kafka-view.sh group <group-id>       # состояние группы: assignment, offsets, LAG
#   infra/kafka/kafka-view.sh tail <topic> [n]       # последние n сообщений (с ключами)
#   infra/kafka/kafka-view.sh send <topic> <key> <json>  # отправить тестовое сообщение
set -euo pipefail

KAFKA_HOST="${KAFKA_HOST:-mq-study-kafka}"
BOOTSTRAP="localhost:9092"
BIN="/opt/kafka/bin"

exec_in_container() {
  docker exec "$KAFKA_HOST" "$@"
}

cmd="${1:-help}"
shift || true

case "$cmd" in
  topics)
    exec_in_container "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
    ;;
  partitions)
    TOPIC="${1:-}"
    if [ -n "$TOPIC" ]; then
      exec_in_container "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe --topic "$TOPIC"
    else
      exec_in_container "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --describe
    fi
    ;;
  offsets)
    # per-partition «last offset» = end offset; для текущих consumer groups —
    # committed offsets и LAG (см. также: group <id>)
    TOPIC="${1:-}"
    if [ -n "$TOPIC" ]; then
      exec_in_container "$BIN/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" 2>/dev/null \
        || exec_in_container "$BIN/kafka-run-class.sh" kafka.tools.GetOffsetShell --broker "$BOOTSTRAP" --topic "$TOPIC" -time -1
    else
      exec_in_container "$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --list
    fi
    ;;
  groups)
    exec_in_container "$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --list
    ;;
  group)
    GROUP_ID="${1:?usage: kafka-view.sh group <group-id>}"
    exec_in_container "$BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP_ID"
    ;;
  tail)
    TOPIC="${1:?usage: kafka-view.sh tail <topic> [n]}"
    N="${2:-50}"
    exec_in_container "$BIN/kafka-console-consumer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
      --from-beginning --max-messages "$N" \
      --property print.key=true --property key.separator=$'\t'
    ;;
  send)
    TOPIC="${1:?usage: kafka-view.sh send <topic> <key> <json>}"
    KEY="${2:?usage: kafka-view.sh send <topic> <key> <json>}"
    JSON="${3:?usage: kafka-view.sh send <topic> <key> <json>}"
    printf '%s\t%s\n' "$KEY" "$JSON" | exec_in_container "$BIN/kafka-console-producer.sh" \
      --bootstrap-server "$BOOTSTRAP" --topic "$TOPIC" \
      --property parse.key=true --property key.separator=$'\t'
    ;;
  help|*)
    sed -n '2,16p' "$0"
    ;;
esac
