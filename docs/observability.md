# Наблюдаемость

Prometheus скрейпит оба инстанса (`app-a:8080`, `app-b:8080` в сети compose), Grafana — два дашборда: **Account Cache (ACC-10x)** и **Outbox: доставка событий в Kafka**. Все счётчики регистрируются eagerly при старте: свежеподнятый инстанс отдаёт нули, а не «no data».

## Кэш (cache-dashboard.json)

| Метрика | Лейблы | Что показывает |
|---|---|---|
| `cache_requests_total` | `result` = hit / stale / miss_lease / wait | Исход каждого GET по кэшу |
| `cache_redis_latency_seconds` | `op` = read/invalidate, `outcome` = success/error | Латентность Redis-вызовов (гистограмма; p50/p99 через `histogram_quantile`) |
| `cache_errors_total` | `operation` | Ошибки Redis, пойманные `SuppressingCacheErrorHandler` |
| `cache_evict_total` | `result` = success/error | Инвалидации Tier 1 (inline, after-commit) |
| `cache_invalidation_total` | `tier` = kafka, `result` | Инвалидации Tier 2 (consumer) |
| `cache_invalidation_errors_total` | `tier`, `reason` | Битые payload'ы (ack без ретрая) |

Панели: hit ratio, p50/p99 latency (read/invalidate), invalidation errors, invalidations inline vs kafka.

## Outbox (outbox-dashboard.json)

| Метрика | Лейблы | Что показывает |
|---|---|---|
| `outbox_events_new_total` | `event_type` | Созданные события (в транзакции) |
| `outbox_events_published_total` | `event_type` | Доставленные в Kafka |
| `outbox_events_rejected_total` | `event_type` | REJECTED после 5 попыток |
| `outbox_pending` | `status` | Текущие NEW/PROCESSING/REJECTED |
| `outbox_delivery_seconds` | `event_type` | Латентность: событие → Kafka (histogram) |
| `outbox_poll_skipped_breaker_open` | — | Пропуски poll при OPEN breaker |
| `outbox_breaker_transitions_total` | `from`, `to` | Переходы состояний breaker |
| `outbox_recovered` | — | Строки, возвращённые reclaimer'ом |
| `kafka_producer_record_send_total` / `record_error_total` | client-метрики | Kafka producer (появляются после первого send) |

Панели: lost-event check (`increase(new[30m]) - increase(published[30m])` — главное «нет ли потери»), throughput created vs published (1m), Kafka producer.

## Health

`GET /actuator/health` — агрегат по реальному стеку (pg, redis, kafka); `/readiness`, `/liveness` — для роутинга. Индикаторы отсутствующих сервисов (mongo/es/jobrunr) отключены — см. [configuration.md](configuration.md#health-и-авто-конфигурации).

## Нагрузочные/проверочные скрипты

| Скрипт | Что делает |
|---|---|
| `deploy/cache-load.sh` | Нагрузка GET по кэшу + проверка счётчиков/Redis |
| `deploy/cache-cross-instance.sh` | Доказывает кросс-инстансную инвалидацию: запись на A, проверка stale на B (PTTL ≤ 69 с) |
| `deploy/outbox-load.sh` | Генерация событий, контроль delivered/lost |

## Как проверить руками

```bash
cd deploy && docker compose up -d
# перед проверкой экспортируйте значение RATE_LIMIT_CLIENT_1_API_KEY из deploy/.env в shell
export RATE_LIMIT_CLIENT_1_API_KEY='<значение из deploy/.env>'
# трафик + событие
for i in 1 2 3; do curl -s -H "X-API-Key: $RATE_LIMIT_CLIENT_1_API_KEY" http://localhost:8081/v1/account/1 >/dev/null; done
curl -X POST localhost:8081/v1/account/1/freeze -H "X-API-Key: $RATE_LIMIT_CLIENT_1_API_KEY" -H 'Content-Type: application/json' -d '{"changedByUserId":1}'
# все таргеты Prometheus должны быть up
curl -s localhost:9090/api/v1/targets | jq '.data.activeTargets[] | {job: .labels.job, health}'
```

Grafana: http://localhost:3000 (admin/admin).

## Rate limiting (ACC-107)

Лимитер учитывает входящие запросы под настроенным префиксом отдельно от итоговых HTTP-ответов. Поэтому во время задержки вход может опережать ответы. Запрос с неизвестным или отсутствующим ключом входит в общий трафик и в 401, но у него нет метки `client`. Служебные маршруты вне префикса в эти метрики не входят.

| Метрика | Что показывает |
|---|---|
| `rate_limit_enabled` | 1 — лимитер включён, 0 — выключен. Ряд присутствует в обоих режимах. |
| `rate_limit_incoming_total` | Все входящие запросы под префиксом при включённом лимитере, включая 401 и 429. |
| `rate_limit_client_incoming_total{client,endpoint}` | Входящие запросы клиентов с действующим ключом. |
| `rate_limit_http_outcomes_total{result}` | `accepted` — 2xx/3xx, `unauthorized` — 401 без действующего ключа, `client_error` — остальные 4xx, кроме 429 лимитера, `server_error` — 5xx, `rejected` — ответ 429 лимитера, `aborted` — HTTP-обработка оборвалась. |
| `rate_limit_requests_total{client,endpoint,result}` | Исходы по известным клиентам. `counted` выделяет 404/405. `rejected` считает решения лимитера об отказе и сохраняет действующий алерт. |
| `rate_limit_refund_results_total{client,endpoint,result}` | `returned` — слот вернули, `no_slot` — слота больше нет, `unconfirmed` — Redis не подтвердил результат. |
| `rate_limit_refunds_total{client,endpoint}` | Только подтверждённые возвраты. 404/405 по-прежнему расходуют квоту. |
| `rate_limit_window_usage_ratio{client,endpoint}` | заполненность окна 0..1 (обновляется только на reserve — при молчащем клиенте замораживается; алерт-база дополнена rejected-rate) |
| `rate_limit_eval_seconds{op,outcome}` | латентность EVAL в Redis, гистограмма (p99 alert > 50ms) |
| `rate_limit_outage_total{client}` | Сбой Redis при резервировании, независимо от стратегии. |
| `rate_limit_outage_strategy_total{strategy}` | `reject` отправляет 503, `allow` пропускает запрос до контроллера. |
| `rate_limit_unauthorized_total` | 401 без действующего ключа. Квота не расходуется. |
| `rate_limit_in_flight_reservations` | запросы между reserve и refund |
| `rate_limit_redis_errors_total{op}` | ошибки Redis по операции reserve/refund |

Avg/max показывают ответы без ошибок (2xx/3xx) по клиенту и категории ручки. Для каждого экземпляра сначала вычисляется прирост счётчика за минуту, затем значения экземпляров складываются. Среднее и максимум берутся за последние 15 минут.

При выключенном лимитере его счётчики перестают расти, а история остаётся видна. Строка статуса различает отсутствие событий, ожидание первых измерений и отсутствие доступных метрик. Если метрики отдаёт один экземпляр, графики показывают его данные с пометкой о неполном покрытии.

Алерты (`deploy/prometheus/alerts.yaml`, группа `rate-limit`): `RateLimiterOutage` (critical), `RateLimitEvalSlowP99`, `ClientNearRateLimit` (usage_ratio > 0.9 —⚠️ gauge замораживается при молчащем клиенте) и `ClientRejectedSpike` (стабильные 429 — активность-базированный комплемент).

### Обновление дашборда

1. Обновить `app-a` и `app-b`, сохраняя текущий JSON на хосте Grafana до завершения проверки.
2. Проверить в Prometheus, что `rate_limit_enabled{job="job-prep"}` и `rate_limit_incoming_total{job="job-prep"}` есть для `app-a` и `app-b`.
3. Заменить `deploy/grafana/rate-limit-dashboard.json` на хосте Grafana. Если нужно перечитать файл, из каталога `deploy` запустить `docker compose up -d --no-deps --force-recreate grafana`. Для отката вернуть предыдущую версию того же JSON.

На локальном стенде сверяем прирост счётчиков для пяти HTTP-ответов: 200, 401, 409, 429 и 500. Ожидаем пять входящих, один ответ без ошибки, два 4xx в общей группе, один 5xx и один 429 в отдельной группе. Точные количества проверяем по разнице исходных счётчиков. Панели показывают скорость за интервал и могут выдавать дробные значения.

Для отдельной проверки насыщения можно использовать `deploy/rate-limit-load.sh [nominal|over]`. Режим `over` должен дать хвост 429.
