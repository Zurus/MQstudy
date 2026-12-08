#!/usr/bin/env bash
# ============================================================================
# ЭТАП 10: финальный учебный инцидент (операторский сценарий, Kafka-режим).
#
# Сценарий (подробности — README «Этап 10», post-mortem — docs/POSTMORTEM-*.md):
#   1. broker'ы подняты (docker compose: postgres + kafka);
#   2. сценарий запускает order-service + ДВА инстанса payment-service
#      (одна consumer group payments-group — как в production);
#   3. БОЛЬШОЙ ПОТОК: N заказов -> все COMPLETED, lag=0;
#   4. ИНЦИДЕНТ: payment-service МЕДЛЕННЫЙ (шлюз +SLOW_MS мс) на обоих
#      инстансах -> новый поток -> lag НАБЛЮДАЕМО РАСТЁТ (backlog в Kafka);
#   5. инстанс B ПАДАЕТ -> rebalance (2 -> 1) -> заказы, созданные пока B
#      мёртв, обрабатывает A -> рестарт B -> rebalance (1 -> 2);
#   6. «лечение» (slowdown снят) -> backlog сгорает, lag=0;
#   7. POISON: POST /internal/incident/poison (order-service) -> запись
#      уходит в orders.events.dlt (INVALID_JSON), ОСТАЛЬНЫЕ заказы
#      продолжают обрабатываться (блока нет);
#   8. сводка: метрики (lag, dlq.events, errors, saga.compensations),
#      GET /internal/recovery, содержимое DLT, COMPLETED в БД.
#
# Использование:
#   docker compose --profile postgres --profile kafka up -d   # broker'ы
#   ./scripts/incident.sh                # N=300, SLOW_MS=500, STOP_WAVE=50
#   N=100 SLOW_MS=1000 STOP_WAVE=20 ./scripts/incident.sh     # свой режим
#
# Требования: bash, curl, docker, maven; порты 8080/8081/8082 свободны
# (сначала остановите уже запущенные сервисы).
# ============================================================================
set -uo pipefail

N="${N:-300}"                 # «большой поток» (волна 1)
SLOW_WAVE="${SLOW_WAVE:-100}" # заказов во время замедления (волна 2)
STOP_WAVE="${STOP_WAVE:-50}"  # заказов, пока инстанс B мёртв (волна 3)
SLOW_MS="${SLOW_MS:-500}"     # искусственная задержка шлюза, мс

ORDER_URL="http://localhost:8080"
PAY_A_URL="http://localhost:8081"
PAY_B_URL="http://localhost:8082"
PG_CONTAINER="mq-study-postgres"

ORDER_PID="" PAY_A_PID="" PAY_B_PID=""

cleanup() {
  [ -n "$PAY_B_PID" ] && kill "$PAY_B_PID" 2>/dev/null
  [ -n "$PAY_A_PID" ] && kill "$PAY_A_PID" 2>/dev/null
  [ -n "$ORDER_PID" ] && kill "$ORDER_PID" 2>/dev/null
  wait 2>/dev/null
  echo "[cleanup] сервисы остановлены"
}
trap cleanup EXIT

step() { echo -e "\n=== $* ==="; }

wait_http() { # url name [seconds]
  local url="$1" name="$2" t="${3:-120}"
  for i in $(seq 1 "$t"); do
    if curl -sf -o /dev/null "$url"; then echo "  $name: up"; return 0; fi
    sleep 1
  done
  echo "  $name: НЕ запустился за ${t}s — проверьте логи"
  return 1
}

# gauge-значение метрики (без jq: первая "value" в JSON)
metric_value() { # base_url name
  curl -sf "$1/actuator/metrics/$2" 2>/dev/null | grep -o '"value":[0-9.]*' | head -1 | cut -d: -f2
}

count_completed() {
  docker exec "$PG_CONTAINER" psql -U app -d paymentdb -tAc \
    "SELECT count(*) FROM payments WHERE status='COMPLETED'" 2>/dev/null
}

count_dlt() {
  curl -sf "$PAY_A_URL/internal/dlq/orders.events.dlt" 2>/dev/null \
    | grep -o '"eventId"' | wc -l
}

cmp() { awk -v a="$1" -v b="$2" -v op="$3" 'BEGIN{exit !(a op b)}'; }

create_orders() { # count label
  local count="$1" label="$2" ok=0
  for i in $(seq 1 "$count"); do
    curl -sf -X POST "$ORDER_URL/api/orders" -H 'Content-Type: application/json' \
      -d "{\"customerId\":\"incident-$RANDOM\",\"productId\":\"incident-product\",\"amount\":100.00,\"quantity\":1,\"channel\":\"incident-$label\"}" \
      -o /dev/null &
    ok=$((ok+1))
    [ $((ok % 50)) -eq 0 ] && wait
  done
  wait
  echo "  $label: создано заказов $ok/$count"
}

# ============================================================================
step "1/8 Брокеры: docker compose (postgres + kafka)"
# ============================================================================
docker compose --profile postgres --profile kafka up -d
docker compose ps | grep -q "healthy" || sleep 15

# ============================================================================
step "2/8 Запуск: order-service (8080) + payment-service A (8081) + B (8082)"
# ============================================================================
mvn -q -pl order-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  > /tmp/10-order.log 2>&1 &
ORDER_PID=$!
mvn -q -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  > /tmp/10-payment-a.log 2>&1 &
PAY_A_PID=$!
mvn -q -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  -Dspring-boot.run.arguments="--server.port=8082" \
  > /tmp/10-payment-b.log 2>&1 &
PAY_B_PID=$!

wait_http "$ORDER_URL/actuator/health" "order-service" 150 || exit 1
wait_http "$PAY_A_URL/actuator/health" "payment-service A" 150 || exit 1
wait_http "$PAY_B_URL/actuator/health" "payment-service B" 150 || exit 1
echo "  consumer group payments-group: 2 участника (A + B)"

# ============================================================================
step "3/8 БОЛЬШОЙ ПОТОК: $N заказов (волна 1) — система справляется"
# ============================================================================
completed_before="$(count_completed)"
create_orders "$N" "волна-1"
for i in $(seq 1 120); do
  lag="$(metric_value "$PAY_A_URL" mq.consumer.lag)"; lag="${lag:-0}"
  cmp "$lag" "0.5" "<" && break
  sleep 5
done
echo "  lag после волны 1: $(metric_value "$PAY_A_URL" mq.consumer.lag) (ожидаемо 0)"

# ============================================================================
step "4/8 ИНЦИДЕНТ: шлюз замедлен на ${SLOW_MS} мс (A и B) -> поток $SLOW_WAVE"
# ============================================================================
curl -sf -X POST "$PAY_A_URL/internal/simulator/slowdown?ms=$SLOW_MS" > /dev/null
curl -sf -X POST "$PAY_B_URL/internal/simulator/slowdown?ms=$SLOW_MS" > /dev/null
echo "  A: $(curl -sf $PAY_A_URL/internal/simulator/state)"
echo "  B: $(curl -sf $PAY_B_URL/internal/simulator/state)"

create_orders "$SLOW_WAVE" "волна-2"
max_lag=0
for i in $(seq 1 60); do
  lag="$(metric_value "$PAY_A_URL" mq.consumer.lag)"; lag="${lag:-0}"
  cmp "$lag" "$max_lag" ">" && max_lag="$lag"
  echo "  t+$((i*5))s lag=$lag (max=$max_lag), COMPLETED=$(count_completed)"
  sleep 5
done
echo "  MAX LAG ВО ВРЕМЯ ИНЦИДЕНТА: $max_lag (backlog в Kafka — ничего не потеряно)"

# ============================================================================
step "5/8 ПАДЕНИЕ ИНСТАНСА B: rebalance (2 -> 1) -> $STOP_WAVE заказов -> рестарт"
# ============================================================================
kill "$PAY_B_PID" 2>/dev/null; wait "$PAY_B_PID" 2>/dev/null
PAY_B_PID=""
echo "  инстанс B остановлен (consumer покинул группу payments-group)"
sleep 10
echo "  mq.consumer.active по A: $(metric_value "$PAY_A_URL" mq.consumer.active) (группа видна sampler'у A)"

create_orders "$STOP_WAVE" "волна-3 (B мёртв)"
for i in $(seq 1 120); do
  lag="$(metric_value "$PAY_A_URL" mq.consumer.lag)"; lag="${lag:-0}"
  cmp "$lag" "0.5" "<" && break
  sleep 5
done
echo "  заказы, созданные пока B мёртв, обработаны A; lag=$(metric_value "$PAY_A_URL" mq.consumer.lag)"

mvn -q -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  -Dspring-boot.run.arguments="--server.port=8082" \
  > /tmp/10-payment-b2.log 2>&1 &
PAY_B_PID=$!
wait_http "$PAY_B_URL/actuator/health" "payment-service B (рестарт)" 150 || exit 1
echo "  инстанс B вернулся: второй rebalance (1 -> 2)"

# ============================================================================
step "6/8 «ЛЕЧЕНИЕ»: slowdown снят -> backlog сгорает"
# ============================================================================
curl -sf -X DELETE "$PAY_A_URL/internal/simulator/slowdown" > /dev/null
curl -sf -X DELETE "$PAY_B_URL/internal/simulator/slowdown" > /dev/null
for i in $(seq 1 180); do
  lag="$(metric_value "$PAY_A_URL" mq.consumer.lag)"; lag="${lag:-0}"
  cmp "$lag" "0.5" "<" && break
  sleep 5
done
echo "  lag: $(metric_value "$PAY_A_URL" mq.consumer.lag) (ожидаемо 0 — backlog сгорел)"
echo "  COMPLETED платежей в БД: $(count_completed)"

# ============================================================================
step "7/8 POISON: POST /internal/incident/poison (order-service)"
# ============================================================================
echo "  $(curl -sf -X POST "$ORDER_URL/internal/incident/poison")"
create_orders 5 "после-яд (проверка: поток не заблокирован)"
sleep 15
dlt_count="$(count_dlt)"
echo "  записей в orders.events.dlt: $dlt_count (попадание poison)"
echo "  содержимое DLT (ключ + причина):"
curl -sf "$PAY_A_URL/internal/dlq/orders.events.dlt" | head -c 600
echo
echo "  заказы из «после-яд» волн обработаны: COMPLETED=$(count_completed)"

# ============================================================================
step "8/8 СВОДКА: метрики + /internal/recovery + итог"
# ============================================================================
echo "--- payment-service A (8081) ---"
echo "  mq.consumer.lag:              $(metric_value "$PAY_A_URL" mq.consumer.lag)"
echo "  mq.consumer.process.time:     $(metric_value "$PAY_A_URL" mq.consumer.process.time) c (avg)"
echo "  mq.consumer.errors:           $(metric_value "$PAY_A_URL" mq.consumer.errors)"
echo "  mq.dlq.events (orders.events): $(curl -sf "$PAY_A_URL/internal/dlq/metrics" | head -c 400)"
echo
echo "--- payment-service B (8082) ---"
echo "  mq.consumer.lag:              $(metric_value "$PAY_B_URL" mq.consumer.lag)"
echo "  mq.consumer.errors:           $(metric_value "$PAY_B_URL" mq.consumer.errors)"
echo
echo "--- order-service (8080) /internal/recovery (компоненты outbox + saga) ---"
curl -sf "$ORDER_URL/internal/recovery"
echo
echo
echo "Ожидаемый итог:"
echo "  * все созданные заказы (кроме poison) -> payment COMPLETED в БД;"
echo "  * max_lag > 0 во время инцидента, в конце lag = 0;"
echo "  * в orders.events.dlt ровно 1 запись (poison, reason INVALID_JSON);"
echo "  * после restart'ов дублей платежей нет (unique(order_id));"
echo "  * /internal/recovery: outbox.pending = 0, saga.pending = 0 (или >0"
echo "    только если компенсация ещё в пути — смотрите mq.saga.compensations);"
echo "  * в логах: 'DUPLICATE OrderCreated ... skipping', 'rebalance', 'POISON message'."
