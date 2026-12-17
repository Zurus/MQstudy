# Задача 32: Rate Limiter + Circuit Breaker

> Блок: **Брокеры и экосистема** | Тег: `task32` | Тест: `Task32Test` | Docker: нет (unit-тесты); да — опционально E2E

## Цель

Защита зависимостей: RateLimiter (токен-бакет, injectable clock) — «не дать уехать» (burst-ограничение); CircuitBreaker (CLOSED/OPEN/HALF_OPEN) — «не бить мёртвого» (fail fast). GatewayResilience: limit -> breaker -> gateway.

## Теория (5–10 минут)

- Rate Limiter (token bucket): N permits/sec, burst B. «Токены» «накапливаются» (инжект clock). Запрос без токена = wait/429. Это ЗАЩИТА ОТ ПЕРЕГРУЗКИ (backpressure), а не «медленность».
- Circuit Breaker: после failureThreshold сбоев в окне -> OPEN (fast-fail, 0 вызовов gateway). После cooldown -> HALF_OPEN (пробный вызов). Успех -> CLOSED. Сбой -> OPEN. Это ЗАЩИТА ОТ «УШЁДШЕЙ» зависимости (не «дожимать» мёртвый сервис, не утащить за собой).
- Почему ОБА: rate limiter — «не слишком быстро» (защита от всплеска); circuit breaker — «не в мёртвого» (защита от зависшей/умершей). Вместе — «resilience» (не «долговечность»!).
- NonRetryableException НЕ открывает breaker (это НЕ «сбой gateway», это «плохой запрос»).

## ТЗ (что нужно сделать)

- RateLimiter: token bucket, injectable clock, permits/sec + burst.
- CircuitBreaker: CLOSED/OPEN/HALF_OPEN, failureThreshold (окно), cooldown.
- GatewayResilience: protect(...) -> limit -> breaker -> gateway; CircuitBreakerOpenException (fast-fail).

## Тест (что проверяет)

- UNIT (без Docker): лимитер (встроенный clock): burst 50 при 10/s, burst 20 -> суммарная задержка > 0, p99 ограничен ~10/s.
- breaker: failureThreshold сбоев в окне -> OPEN (CircuitBreakerOpenException, 0 вызовов gateway); cooldown -> HALF_OPEN, пробный успех -> CLOSED; NonRetryableException НЕ открывает breaker.
- (E2E опционально: под нагрузкой waits > 0, gateway ограничен.)

## Как работает тест

common (test): RateLimiterTest, CircuitBreakerTest (unit). payment (test): GatewayResilienceTest (unit). Injectable clock (вместо System.currentTimeMillis).

## Подсказки (спойлер)

<details>
<summary>раскрыть</summary>

- Injectable clock — тестовый приём: «время» задаём извне (FakeClock). Не «ждём» в тесте реальные секунды.
- HALF_OPEN — «пробный» вызов: один. Успех -> CLOSED (все вызовы), сбой -> OPEN. Не «half-open на всех».

</details>

## Эталонное решение (сниппеты из reference/v1.0)

Полный просмотр файла эталона (ветка `main` / тег `reference/v1.0` — эталон, не изменять):

```bash
git show reference/v1.0:common/src/main/java/com/example/mq/common/resilience/RateLimiter.java
git show reference/v1.0:common/src/main/java/com/example/mq/common/resilience/CircuitBreaker.java
git show reference/v1.0:payment-service/src/main/java/com/example/mq/payment/resilience/GatewayResilience.java
```

Ключевые места:

- `common/src/main/java/com/example/mq/common/resilience/RateLimiter.java` — `class RateLimiter`
- `common/src/main/java/com/example/mq/common/resilience/CircuitBreaker.java` — `class CircuitBreaker`
- `payment-service/src/main/java/com/example/mq/payment/resilience/GatewayResilience.java` — `class GatewayResilience`

## Самопроверка

- Логи: breaker OPEN/HALF_OPEN/CLOSED (transitions).
- GatewaySimulator: count вызовов (0 при OPEN).

## Подшаг «Ваш тест»

Добавь ассерт: при OPEN gateway.count == 0 (ни одного вызова за окно).
