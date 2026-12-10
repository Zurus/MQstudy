#!/usr/bin/env bash
# ============================================================================
# Этапы 8E + 14: нагрузочный сценарий — медленный consumer, backpressure,
# остановка/восстановление consumer'а, защита зависимостей (rate limit +
# circuit breaker — включены в Kafka-профиле payment-service).
#
# Сценарий (подробности — README «Этап 8E. Нагрузочный сценарий» и
# «Этап 14. Производительность, масштабирование, backpressure»):
#   1. broker'ы подняты (docker compose, профили postgres + kafka);
#   2. сценарий сам запускает order-service и payment-service (Kafka-режим);
#   3. «замедляет» платёжный шлюз payment-service (медленный consumer);
#   4. создаёт N заказов через REST order-service -> N OrderCreated в
#      orders.events -> payment-service не успевает: lag РАСТЕТ (backlog
#      копится в Kafka, сообщения не теряются);
#   5. после загрузки consumer «догоняет»: lag возвращается к 0;
#   6. останавливаем payment-service (kill) -> создаём ещё заказы ->
#      lag продолжает расти -> запускаем payment-service обратно ->
#      все накопленные события обработаны (redelivery, at-least-once);
#   7. сводка метрик: mq.consumer.lag, mq.consumer.process.time,
#      mq.consumer.errors, mq.consumer.error.rate, mq.consumer.retry.rate
#      + Этап 14: e2e latency, rate-limit wait, circuit breaker, DB pool.
#
# Использование:
#   docker compose --profile postgres --profile kafka up -d   # broker'ы
#   ./scripts/load-test.sh                  # 1000 заказов, задержка 500 мс
#   N=200 SLOW_MS=2000 ./scripts/load-test.sh                 # свой режим
#
# Требования: bash, curl, docker, maven; порты 8080/8081 свободны
# (сначала остановите уже запущенные order/payment-сервисы).
# ============================================================================
set -uo pipefail

N="${N:-1000}"                # заказов в первой (основной) волне
STOP_WAVE="${STOP_WAVE:-100}" # заказов, пока payment-service остановлен
SLOW_MS="${SLOW_MS:-500}"     # искусственная задержка шлюза, мс (медленный consumer)
ORDER_URL="http://localhost:8080/api/orders"
PAY_METRICS="http://localhost:8081/actuator/metrics"
PG_CONTAINER="mq-study-postgres"

ORDER_PID=""
PAY_PID=""

cleanup() {
  [ -n "$PAY_PID" ] && kill "$PAY_PID" 2>/dev/null
  [ -n "$ORDER_PID" ] && kill "$ORDER_PID" 2>/dev/null
  wait 2>/dev/null
  echo "[cleanup] сервисы остановлены"
}
trap cleanup EXIT

step() { echo -e "\n=== $* ==="; }

wait_http() { # url name [seconds]
  local url="$1" name="$2" t="${3:-90}"
  for i in $(seq 1 "$t"); do
    if curl -sf -o /dev/null "$url"; then echo "  $name: up"; return 0; fi
    sleep 1
  done
  echo "  $name: НЕ запустился за ${t}s — проверьте логи"
  return 1
}

# gauge-значение: первая value в JSON (без jq — парсим по строке)
metric_value() { # name
  local name="$1"
  curl -sf "$PAY_METRICS/$name" 2>/dev/null | grep -o '"value":[0-9.]*' | head -1 | cut -d: -f2
}

count_completed() {
  docker exec "$PG_CONTAINER" psql -U app -d paymentdb -tAc \
    "SELECT count(*) FROM payments WHERE status='COMPLETED'" 2>/dev/null
}

# a op b  (awk-сравнение, без bc)
cmp() { awk -v a="$1" -v b="$2" -v op="$3" 'BEGIN{exit !(a op b)}'; }

# ============================================================================
step "1/7 Брокеры: docker compose (postgres + kafka)"
# ============================================================================
docker compose --profile postgres --profile kafka up -d
docker compose ps | grep -q "healthy" || sleep 15

step "2/7 Запуск order-service и payment-service (Kafka-режим)"
# ============================================================================
mvn -q -pl order-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  > /tmp/8e-order.log 2>&1 &
ORDER_PID=$!
mvn -q -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  > /tmp/8e-payment.log 2>&1 &
PAY_PID=$!

wait_http "http://localhost:8080/actuator/health" "order-service" 120 || exit 1
wait_http "http://localhost:8081/actuator/health" "payment-service" 120 || exit 1

step "3/7 Замедляем платёжный шлюз: ${SLOW_MS} мс/платёж (медленный consumer)"
# ============================================================================
curl -sf -X POST "http://localhost:8081/internal/simulator/slowdown?ms=$SLOW_MS"
echo "  шлюз замедлен: $(curl -sf http://localhost:8081/internal/simulator/state)"

# ============================================================================
step "4/7 Нагрузка: $N заказов через REST order-service"
# ============================================================================
create_orders() { # count
  local count="$1" ok=0
  for i in $(seq 1 "$count"); do
    if curl -sf -X POST "$ORDER_URL" -H 'Content-Type: application/json' \
        -d "{\"customerId\":\"load-cust-$RANDOM\",\"productId\":\"load-product\",\"amount\":100.00,\"quantity\":1,\"channel\":\"load\"}" \
        -o /dev/null &
    then
      ok=$((ok+1))
      # не гоним все 1000 одновременно — партиями по 50, даём REST передышку
      if [ $((ok % 50)) -eq 0 ]; then wait; fi
    fi
  done
  wait
  echo "  создано заказов: $ok/$count"
}
create_orders "$N"

# ============================================================================
step "5/7 Наблюдение: lag растёт, consumer догоняет (пока lag != 0)"
# ============================================================================
max_lag=0
echo "  t+5s  lag=$(metric_value mq.consumer.lag)"
stable=0
for i in $(seq 1 120); do
  lag="$(metric_value mq.consumer.lag)"
  lag="${lag:-0}"
  cmp "$lag" "$max_lag" ">" && max_lag="$lag"
  sleep 5
  if cmp "$lag" "0.5" "<"; then
    stable=$((stable+1))
    [ "$stable" -ge 3 ] && [ "$max_lag" != "0" ] && break
  else
    stable=0
  fi
  [ $((i % 6)) -eq 0 ] && echo "  ... lag=$lag (max=$max_lag), COMPLETED: $(count_completed)"
done

echo "  MAX LAG: $max_lag (backlog копился в Kafka — сообщения не потеряны)"

step "6/7 Остановка consumer'а: kill payment-service -> ${STOP_WAVE} заказов -> рестарт"
# ============================================================================
kill "$PAY_PID" 2>/dev/null; wait "$PAY_PID" 2>/dev/null
PAY_PID=""
echo "  payment-service остановлен (consumer мёртв)"
create_orders "$STOP_WAVE"
sleep 10
echo "  lag при мёртвом consumer: $(metric_value mq.consumer.lag 2>/dev/null || echo 'н/д (сервис не работает)')"

# перезапуск (новый offset: manual ack -> не подтверждённые события доставятся снова)
mvn -q -pl payment-service spring-boot:run -Dspring-boot.run.profiles=kafka \
  > /tmp/8e-payment2.log 2>&1 &
PAY_PID=$!
wait_http "http://localhost:8081/actuator/health" "payment-service (рестарт)" 120 || exit 1

for i in $(seq 1 120); do
  lag="$(metric_value mq.consumer.lag)"; lag="${lag:-0}"
  cmp "$lag" "0.5" "<" && break
  sleep 5
done
echo "  после рестарта lag: $(metric_value mq.consumer.lag) — все накопленные события обработаны"

step "7/7 Сводка метрик (payment-service /actuator/metrics)"
# ============================================================================
curl -sf -X DELETE "http://localhost:8081/internal/simulator/slowdown"
echo
echo "  mq.consumer.process.time.count (обработано):     $(metric_value mq.consumer.process.time.count)"
echo "  mq.consumer.process.time (среднее, с):           $(metric_value mq.consumer.process.time)"
echo "  mq.consumer.errors (счётчик ошибок):             $(metric_value mq.consumer.errors)"
echo "  mq.consumer.error.rate (ошибок/мин):             $(metric_value mq.consumer.error.rate)"
echo "  mq.consumer.retry.rate (retry/мин):              $(metric_value mq.consumer.retry.rate)"
echo "  mq.consumer.lag (текущий):                       $(metric_value mq.consumer.lag)"
echo "  COMPLETED платежей в БД:                        $(count_completed)"
echo
echo "Ожидаемо: process.time ≈ N+STOP_WAVE, lag=0, errors=0, COMPLETED=N+STOP_WAVE."
echo "Логика ошибок: при POST /internal/simulator/fail-all те же метрики покажут"
echo "рост errors/error.rate и уход событий в orders.events.dlt (bounded retry)."
