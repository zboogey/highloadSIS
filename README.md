# SIS #4: Scale-out and resilience (T9. Image Hosting, metadata)

Продолжение SIS #1–#3 (тот же Image Metadata Service на Go). Описание прошлых этапов: [`docs/SIS2.md`](docs/SIS2.md) (gRPC, кеш, fault injection), [`docs/SIS3.md`](docs/SIS3.md) (индексы, партиции, реплика, PgBouncer).

В SIS #4 сервис:

1. Получил **кеш списков** (галерея пользователя, лента тега) поверх кеша картинок из SIS #2.
2. Обрабатывает загрузки **асинхронно через Kafka**: transactional outbox → topic `image.uploaded` → отдельный deployment `worker` (consumer group), ретраи и DLQ.
3. Получил **паттерны устойчивости**: circuit breaker на каждую зависимость, bulkhead + load shedding (429), stale-on-error, fallback реплика → primary, graceful drain.
4. Разворачивается в **Kubernetes** (kind) с **HPA** для API и воркера.
5. Прогоняется **нагрузочным тестом k6** внутри кластера, по итогам **анализ узких мест**.

## Что сделано и где это лежит

| Что | Где |
|---|---|
| Кеш списков: первая страница галереи / ленты тега в Redis hash, soft TTL + hard TTL, singleflight, инвалидация | `internal/service/service.go` (`cachedList`, `invalidateLists`), `internal/cache/cache.go` (`GetList/SetList/DelLists`) |
| Transactional outbox: событие пишется в той же транзакции, что `PENDING → PROCESSING` | `migrations/004_outbox.sql`, `store.MarkProcessing` |
| Relay outbox → Kafka (`DELETE … FOR UPDATE SKIP LOCKED RETURNING`, produce sync, commit) | `store.ClaimOutbox`, `internal/bus/kafka.go` (`Relay`) |
| Consumer group `image-processor`: at-least-once, ретраи с backoff, DLQ `image.uploaded.dlq` | `internal/bus/kafka.go` (`Consumer`), `cmd/worker/` |
| Метрики воркера: processed / retried / DLQ, e2e lag p50/p95/p99, outbox backlog | `internal/bus/stats.go`, `GET :8081/metrics` |
| Circuit breaker (primary, replica, Redis, Kafka produce) | `internal/resilience/breaker.go`, `store/guard.go`, `cache.NewRedis` |
| Bulkhead + load shedding → 429 / `RESOURCE_EXHAUSTED` + `Retry-After` | `internal/resilience/bulkhead.go`, `service.enter`, `restapi`, `grpcapi` |
| Чтения списков: реплика с бюджетом 150 мс, иначе primary | `store.listReplica` |
| Readiness с состоянием брейкеров, drain после SIGTERM | `cmd/server/main.go` (`/readyz`, `-drain`) |
| K8s-манифесты: StatefulSet'ы БД/Kafka, Deployment'ы API и воркера, HPA, PDB | `k8s/` |
| Нагрузочный тест k6 (4 сценария, ramping arrival rate) | `loadtest/k6.js` |
| Поднять кластер / прогнать нагрузку / снять таймлайн HPA | `scripts/k8s-up.sh`, `scripts/loadtest.sh`, `scripts/plot_timeline.py` |
| Хаос-тесты на compose | `scripts/chaos.sh` → `results/sis4/chaos_log.txt` |
| Тесты: брейкер и bulkhead, outbox → Kafka → consumer → DLQ на настоящих PostgreSQL и Kafka | `internal/resilience/breaker_test.go`, `internal/bus/kafka_test.go` |

## Архитектура после SIS #4

```mermaid
flowchart LR
    C[клиенты / k6] -->|"REST :8080, gRPC :9090"| API["api Deployment<br/>HPA 2–8 pods, CPU 60%<br/>breakers · bulkheads"]
    API --> R[(Redis<br/>картинки + первые страницы списков)]
    API --> B{{PgBouncer<br/>transaction mode}}
    B --> P[("PostgreSQL primary<br/>images · image_tags · outbox")]
    B --> RR[("PostgreSQL replica")]
    P ==> RR
    P -. "outbox rows" .-> W
    W["worker Deployment<br/>HPA 1–6 pods<br/>relay + consumer"] -->|produce| K[["Kafka<br/>image.uploaded, 12 partitions"]]
    K -->|"consumer group<br/>image-processor"| W
    W -->|"MarkReady,<br/>invalidate lists"| B
    W --> R
    W -->|"после 3 попыток"| DLQ[["image.uploaded.dlq"]]

    classDef new fill:#e7f5ff,stroke:#1971c2
    class W,K,DLQ new
```

Путь загрузки: `POST /v1/images` (PENDING) → клиент кладёт файл по presigned URL → `POST /v1/images/{id}/complete` возвращает **202** сразу после коммита `PROCESSING + outbox`. Всё остальное (ресайз, CDN-URL вариантов, `READY`, инвалидация списков) делает воркер.

## Кеширование

| Что | Ключ | Политика | Инвалидация |
|---|---|---|---|
| Картинка по id (с SIS #2) | `img:{id}` | cache-aside, TTL 1 ч ± jitter, негативный кеш 60 с | `Update`, `Delete`, `MarkReady` |
| Галерея пользователя (первая страница, чужой зритель) | hash `ls:user:{owner}`, поле = limit | soft TTL 30 с, hard TTL 10 мин | любое изменение картинок владельца |
| Лента тега (первая страница) | hash `ls:tag:{tag}`, поле = limit | soft TTL 15 с, hard TTL 10 мин | `MarkReady` / `Update` / `Delete` картинки с этим тегом |

Почему так:
- Кешируется только **первая страница без курсора**: это то, что открывают почти всегда. Страницы по курсору редкие и кешируются плохо (каждый курсор уникален).
- **Своя галерея не кешируется**: после загрузки владелец должен сразу видеть картинку (read-your-writes из SIS #3). Чужим зрителям видны только публичные `READY`-картинки, это один и тот же список для всех, поэтому в поле hash'а только `limit`.
- Все варианты одного списка лежат в одном hash, поэтому инвалидация это один `DEL` ключа, без `SCAN` по шаблону.
- **Soft / hard TTL**: после 15–30 с запись считается несвежей и перечитывается, но лежит ещё 10 мин. Если база в этот момент недоступна (брейкер открыт, таймаут, bulkhead полон), отдаём несвежий список вместо ошибки (stale-on-error).
- **singleflight**: при протухании горячего тега (`nature`) в базу идёт один запрос на под, а не сотни (защита от cache stampede).

## Асинхронная обработка через Kafka

**Проблема двойной записи.** Если в `Complete` сначала закоммитить `PROCESSING` в PostgreSQL, а потом отправить событие в Kafka, то падение пода или недоступность Kafka между этими шагами оставят картинку в `PROCESSING` навсегда. Если сначала Kafka, а потом коммит, воркер может получить событие о картинке, которой ещё нет.

**Решение: transactional outbox.** `MarkProcessing` в одной транзакции меняет статус и вставляет строку в `outbox` (только при реальном переходе `PENDING → PROCESSING`, повторный `complete` событие не дублирует). Relay в воркере забирает пачку до 500 строк через `DELETE … FOR UPDATE SKIP LOCKED RETURNING`, синхронно отправляет их в Kafka и только потом коммитит. Ошибка Kafka → rollback, строки остаются в outbox. Несколько реплик воркера разбирают outbox параллельно, `SKIP LOCKED` не даёт им взять одни и те же строки.

**Consumer.** Group `image-processor`, ключ сообщения = `image_id`, 12 партиций (верхняя граница полезных реплик воркера). Offset коммитится после обработки всей пачки, поэтому доставка at-least-once. Обработка идемпотентна: `MarkReady` переводит только `PROCESSING → READY`, повторная доставка ничего не ломает. Ошибка обработки → ретраи с backoff 100 мс · 4ⁿ, после 3 попыток сообщение уходит в `image.uploaded.dlq` с заголовками `error`, `attempts`, `source` (topic/partition/offset), а партиция идёт дальше. Нечитаемое сообщение (poison) сразу уходит в DLQ.

**Масштабирование.** Воркер stateless, реплик может быть до числа партиций. При ребалансе (HPA добавил под) незакоммиченные сообщения передоставляются, это нормально из-за идемпотентности. При SIGTERM воркер дожидается текущей пачки, коммитит offset и только потом выходит из группы.

## Паттерны устойчивости

| Паттерн | Где | От чего защищает | Проверка (`results/sis4/chaos_log.txt`) |
|---|---|---|---|
| Transactional outbox | `Complete` → `outbox` | Kafka недоступна: загрузки продолжают приниматься | Kafka остановлена: `complete` вернул 202 ×5, backlog outbox = 5; после старта Kafka все 5 в `READY` за 6 с, backlog 0 |
| Circuit breaker (Redis, 20 мс на операцию) | `cache.NewRedis` | мёртвый Redis не добавляет таймаут к каждому запросу | Redis остановлен: первые 6 GET по ~63 мс, после открытия брейкера ~1 мс (идём сразу в PostgreSQL); после старта Redis брейкер закрылся |
| Circuit breaker + бюджет на реплику | `store.listReplica` | мёртвая или отстающая реплика | реплика остановлена: лента тега без кеша 200 за 4 мс (через primary), из кеша 200 за 1 мс |
| Circuit breaker (primary) | `store.Guarded` | база лежит: быстрый 503 вместо очереди горутин на таймаутах | открытый брейкер виден в `/readyz` |
| Bulkhead + load shedding | `service.enter`: get 24, list 12, write 12 на под, ожидание 50 мс | перегрузка: лишние запросы получают 429 + `Retry-After` вместо очереди и таймаутов | compose: все 8 544 ошибки были 429, 5xx нет; кластер: 3 906 отказов, 95 % на двух исходных подах до scale-out |
| Stale-on-error | `cachedList` | база недоступна: списки отдаются из несвежего кеша | |
| Retries + DLQ | `bus.Consumer` | битое сообщение не блокирует партицию | poison-сообщение: `dead_lettered` 0 → 1, заголовки `error`, `attempts`, `source` |
| At-least-once + идемпотентность | `MarkReady`, commit после пачки | воркер убит посреди обработки | SIGKILL воркера во время потока загрузок: 21/60 готовы в момент убийства, все 60 в `READY` через 8 с после рестарта, новый процесс обработал 41 сообщение (остаток + передоставка) |
| Таймауты на каждом шаге | `statement_timeout` 300 мс, Redis 20 мс, produce 5 с, обработка задачи 30 с | зависшая зависимость не держит запрос дольше дедлайна | |
| Graceful drain | `/readyz` → 503 на 5 с после SIGTERM, потом shutdown | rolling update и scale-in HPA без обрыва запросов | |

## Kubernetes

`k8s/` собирается через kustomize в namespace `imagehost`:

| Объект | Зачем |
|---|---|
| `postgres`, `postgres-replica` StatefulSet | primary + streaming replica из SIS #3 (тот же `pg_hba.conf` и entrypoint реплики через ConfigMap) |
| `pgbouncer`, `redis` Deployment | пул соединений и кеш; Redis `maxmemory 256mb`, `volatile-lru` |
| `kafka` StatefulSet | один брокер KRaft, автосоздание топиков выключено, топики создаёт воркер (`EnsureTopics`) |
| `api` Deployment + Service NodePort 30080 | 2–8 подов, requests 250m / limits 1 CPU, `GOMAXPROCS` из `limits.cpu`, readiness `/readyz`, PDB `minAvailable: 1` |
| `worker` Deployment | 1–6 подов, `-concurrency 4`, `-work 20ms` (CPU-работа вместо ресайза), relay + consumer |
| HPA `autoscaling/v2` | по CPU 60 %; scale-up без окна стабилизации, scale-down окно 60 с (api) и 120 с (worker, чтобы не ребалансить группу на каждом колебании) |
| `metrics-server` | ставится скриптом с `--kubelet-insecure-tls` (kind) |
| Job `seed` | 200 000 картинок через `dbbench seedapp` |

## Нагрузочный тест

`loadtest/k6.js`, `ramping-arrival-rate` (открытая модель: k6 держит заданный RPS, а не число пользователей, поэтому деградация видна как рост латентности и `dropped_iterations`, а не как падение RPS):

| Сценарий | Доля | Запрос |
|---|---|---|
| get | 70 % | `GET /v1/images/{id}`, id равномерно по 200k |
| gallery | 15 % | `GET /v1/users/{owner}/images`, владелец со скосом |
| tag | 10 % | `GET /v1/tags/{tag}/images`, тег со скосом (Zipf-подобно) |
| upload | 5 % | `POST /v1/images` + `POST /v1/images/{id}/complete` |

Профиль в кластере: 1 мин прогрев на 20 % → 2 мин рост до `RATE` (по умолчанию 1500 RPS) → 4 мин держим → 1 мин спад. `scripts/loadtest.sh` запускает k6 как Job внутри кластера и каждые 5 с пишет в `results/sis4/timeline.csv`: реплики и CPU обоих HPA, CPU каждого компонента (`kubectl top`), активные соединения PostgreSQL, lag consumer group, backlog outbox, e2e lag воркера. В конце строит `timeline.png` и сохраняет `k6_summary.json`, `hpa_describe.txt`, `events.txt`.

### Прогон на одном инстансе (docker compose, 2 vCPU)

Базовая точка до горизонтального масштабирования: один под API, один воркер, всё и k6 на одной машине с 2 vCPU. Цель 1200 RPS, 15 с прогрев, 45 с рост, 60 с полка. Сырые данные в `results/sis4/compose/`.

| | значение |
|---|---|
| Достигнуто | 909 RPS (113 691 запрос), 2 385 итераций k6 не смог запустить (`dropped_iterations`) |
| GET по id | p50 51 мс, p95 289 мс, p99 498 мс, 9.2 % ответов 429 |
| Галерея / тег | p50 49 / 45 мс, p99 534 / 501 мс, 3.5 / 3.2 % ответов 429 |
| Create / complete | p99 533 / 537 мс, 7.3 / 5.6 % ответов 429 |
| Ошибки | 8 544 отказа bulkhead'ов, это и есть все ошибки; 5xx нет, брейкеры закрыты |
| Асинхронный путь | 4 793 события, backlog outbox 0, e2e lag p50 174 мс, p95 383 мс (на 300 RPS было 56 / 85 мс) |
| CPU (медиана по `docker stats`) | server 29 %, k6 28 %, worker 26 %, postgres 17 %, replica 11 %, kafka 8 %, pgbouncer 7 %, redis 5 % |

Что из этого следует:
- Одному инстансу на 2 vCPU потолок ~900 RPS. Упираемся не в один компонент, а в **общий CPU хоста**: сумма всех контейнеров плюс k6 занимает оба ядра, латентность каждого шага растёт, запросы дольше держат слоты bulkhead'ов.
- **Bulkhead'ы сработали как задумано**: когда слоты заняты больше 50 мс, запрос сразу получает 429 вместо того, чтобы копиться в очереди. Поэтому p50 держится на ~50 мс, а не уходит в секунды, и ни один запрос не упал с 5xx.
- Больше всего отказов у GET по id: k6 выбирает id равномерно из 200k, поэтому кеш картинок в коротком тесте прогрет слабо и почти каждый GET доходит до primary. Списки со скосом в основном отдаются из кеша, у них отказов в 3 раза меньше.
- Асинхронный путь не узкое место: outbox не копится, lag вырос из-за общей нехватки CPU, а не из-за Kafka.

### Прогон в Kubernetes с HPA

kind, один узел внутри Docker Desktop. k6 запущен Job'ом внутри кластера, цель 1500 итераций/с на полке (≈ 1575 HTTP-запросов/с, upload делает два запроса). Сырые данные в `results/sis4/`: `timeline.csv`, `k6_summary.json`, `hpa_describe.txt`, `events.txt`, `api_readyz.txt`, `top_pods_end.txt`.

![timeline](results/sis4/timeline.png)

**Итог по k6** (за весь профиль 8 мин):

| | p50 | p95 | p99 | max | ошибки | порог |
|---|---|---|---|---|---|---|
| GET по id | 0.96 мс | 58 мс | 251 мс | 1.5 с | 1.01 % | p99 < 100 мс, < 1 % ✗ |
| галерея | 1.6 мс | 59 мс | 246 мс | 1.6 с | 0.30 % | p99 < 200 мс ✗ |
| лента тега | 1.4 мс | 57 мс | 237 мс | 1.6 с | 0.24 % | p99 < 200 мс ✗ |
| create | 3.2 мс | 79 мс | 300 мс | 1.3 с | 0.81 % | p99 < 500 мс ✓ |
| complete | 2.6 мс | 61 мс | 226 мс | 0.7 с | 0.24 % | p99 < 500 мс ✓ |

552 156 запросов. k6 не смог запустить 5 048 итераций из ~531 000, это 0.95 %: заданный RPS почти весь подан. Средние 1150 req/s в шапке графика посчитаны по всему профилю вместе с прогревом и спадом, на полке шло ~1575 req/s. Отказов bulkhead'ов (429) на подах 3 906, это ~90 % всех ошибок. Остальные ~440 ошибок по этим артефактам не разобрать, k6 не сохранил разбивку по статус-кодам. Асинхронный путь: DLQ 0, ошибок relay 0, upload → READY p50 44 мс, p95 136 мс, p99 255 мс.

**По фазам** (по `timeline.csv`, время от старта скрипта, k6 стартует на несколько секунд позже):

| Фаза | Нагрузка | api pods | api CPU, % от request | worker pods | CPU всего (без k6) | pg active | kafka lag | outbox | upload → READY p95 |
|---|---|---|---|---|---|---|---|---|---|
| прогрев 0–60 с | 300 it/s | 2 | 0–19 | 1 → 2 | 0.1–1.0 ядра | 1 | 0–1 | 0–2 | 450 → 120 мс |
| рост 60–180 с | 300 → 1500 | 2, третий под с 173 с | 30 → 70 | 2 → 6 | 1.0–2.7 ядра | 1–2 | 0–3 | 0–2 | 75–120 мс |
| полка 180–420 с | 1500 | 3 → 4 (235 с) → 5 (348 с) | 57–81 | 6 (максимум) | 2.8–3.6 ядра | 1–5 | 1–9 | 0–5, всплеск 24 на 408 с | 91–139 мс |
| спад 420–480 с | 1500 → 0 | 5 | 61 → 36 | 6 | 3.7 → 2.3 ядра | 1–5 | 13 → 0 | 16 → 0 | 120–141 мс |

### Анализ узких мест

**1. Ошибки и хвост латентности появились, пока HPA догонял нагрузку.** Отказы bulkhead'ов распределились по подам так: 2 089 и 1 640 на двух исходных подах, 145, 32 и 0 на подах, созданных на 173, 235 и 348 секунде. 95 % отказов пришлись на исходные поды, то есть на время, когда их было всего два. Нагрузка росла с 60-й секунды, а CPU API перешёл порог 60 % только на ~150-й. Решение о третьем поде HPA принял на 152-й секунде, под стал ready на 173-й. Получается ~90 с роста нагрузки на двух подах и ещё ~20 с от решения до готового пода. Bulkhead'ы своё сделали: лишние запросы получали 429 не позже чем через 50 мс ожидания, вместо того чтобы копиться в очереди, и медиана осталась ~1 мс.

**2. CPU плохо подходит как сигнал для API.** На полке 5 подов тратили вместе 600–700m на ~1575 req/s, это ~0.45 мс CPU на запрос. Каждый под использовал ~130m из лимита в 1 CPU, то есть поды не были перегружены по CPU. Процент считается от request (250m), поэтому HPA видит «70 %» уже при 175m. Слоты bulkhead'а занимаются не вычислениями, а ожиданием Redis и PostgreSQL. Это видно на росте: на двух подах CPU ~30 % от request, а отказы уже идут. Вероятная причина: k6 берёт id равномерно из 200k. За 8 минут это ~368k GET'ов, из них ~46 % первые обращения к id, то есть промахи кеша, которые идут в primary. Это гипотеза: в артефактах нет латентности по фазам и счётчика промахов, чтобы проверить её напрямую.

**3. База не узкое место.** Активных запросов на primary 1–5 при пуле PgBouncer 16. Postgres занимал 0.4–0.5 ядра на полке, пик 0.69 на 433-й секунде. Брейкеры primary и реплики закрыты на всех подах (`api_readyz.txt`). Чтения без кеша укладываются в несколько миллисекунд, их перегрузкой база не страдает. Хвост рождается выше, в очереди к слотам пода.

**4. Воркер упёрся в maxReplicas, но не в пропускную способность.** Все 6 подов (максимум HPA) работали всю полку при CPU 80–113 % от request. Тем не менее lag группы не превышал 9 сообщений, outbox не копился (кроме всплеска из п. 5), upload → READY p95 91–139 мс. CPU воркера ≈ (загрузок/с) × 20 мс: 75 загрузок/с × 20 мс = 1.5 ядра, измерено 1.2–1.5. Цель 60 % от request 250m это 150m на под, при таком весе задачи HPA хотел бы ~10 подов. Это несоответствие сигнала и request, а не недостаток мощности. Настоящий потолок появится при росте загрузок примерно в 2 раза: ~3 ядра на воркеры и не больше 12 подов (12 партиций).

**5. Короткий всплеск на границе полки и спада.** На 408–433-й секунде outbox вырос до 24 строк, lag до 13, одновременно у primary пик CPU 0.69 ядра. За ~15 с всё рассосалось само, без ретраев и DLQ. Это локальная пауза записи в primary (по времени похоже на checkpoint или autovacuum, отдельно не проверялось). Outbox поглотил её, клиенты этого не заметили.

**6. Потолок стенда.** На полке поды вместе тратили 2.8–3.6 ядра, плюс сам k6 (request 1 CPU) на том же единственном узле kind. Все компоненты делят CPU одной VM Docker Desktop, поэтому часть хвоста p99 это соседство с k6 и воркерами, а не сам сервис.

**Что поменять, по убыванию эффекта:**

| Узкое место | Изменение | Ожидаемый эффект |
|---|---|---|
| HPA API реагирует на CPU, а держат слоты I/O | скейлить по RPS или занятости bulkhead'ов (Prometheus Adapter / KEDA), минимум 3 пода на пиковые часы | ранний scale-out на росте, меньше 429 на исходных подах |
| холодный кеш картинок | прогрев популярных id при старте, request coalescing для GET (singleflight уже есть у списков) | меньше промахов в первые минуты, ниже p99 GET |
| HPA воркера по CPU | KEDA Kafka scaler по lag, request воркера ~300m по реальному потреблению | воркеров столько, сколько нужно по lag, а не 6 при пустой очереди |
| запас по росту загрузок | 24 партиции, предел реплик воркера по числу партиций | рост воркеров дальше 12 |
| общий узел | многоузловой кластер, k6 вне кластера | p99 без влияния соседей |

## Ограничения и что дальше

- Числа compose-прогона сняты на 2 vCPU, где k6 и все компоненты делят одну машину. Абсолютные значения занижены, важны соотношения и поведение под перегрузкой.
- При первом старте в кластере api и worker несколько раз перезапускались, пока PostgreSQL и Kafka не стали ready (`events.txt`, BackOff). Это не мешает тесту, но в продакшене стоит дождаться зависимостей initContainer'ом.
- Kafka и PostgreSQL в кластере по одной реплике: устойчивость к потере узла здесь проверяется только для stateless-частей (API, воркер). Для продакшена: 3 брокера с `min.insync.replicas=2`, Patroni для PostgreSQL.
- HPA воркера по CPU это приближение. Правильный сигнал для consumer'а это lag группы: KEDA с Kafka scaler'ом скейлит по `lag / partitions` и умеет scale-to-zero.
- Кеш списков без версионирования: между `DEL` и записью свежего значения старый singleflight-загрузчик теоретически может положить устаревший список. Окно ограничено soft TTL (15–30 с), для ленты это приемлемо.

## Запуск

Compose (только Docker Desktop):

| Команда | Что делает |
|---|---|
| `docker compose up -d --build` | primary + реплика + PgBouncer + Redis + Kafka + API (:8080, :9090) + worker (:8081) |
| `make test` | `go test ./...`, включая интеграционные тесты на PostgreSQL и Kafka |
| `make chaos` | 5 сценариев отказов → `results/sis4/chaos_log.txt` |
| `RATE=1200 make loadtest-compose` | k6 против одного инстанса → `results/sis4/compose/` |
| `curl localhost:8080/readyz` | состояние брейкеров и bulkhead'ов |
| `curl localhost:8081/metrics` | processed / DLQ / e2e lag / outbox backlog |

Kubernetes (kind, ~8 GB памяти для Docker Desktop):

```bash
brew install kind kubectl
make k8s-up          # кластер, metrics-server, весь стек, сид 200k картинок (~5 мин)
make loadtest        # k6 Job на ~8 мин, таймлайн HPA → results/sis4/
kubectl -n imagehost get hpa -w      # в соседнем терминале: как растут реплики
make k8s-down
```

`K8S_CONTEXT=docker-desktop make k8s-up` разворачивает то же самое во встроенный Kubernetes Docker Desktop вместо kind. `RATE=2000 make loadtest` меняет целевую нагрузку.

## Структура (новое в SIS #4)

```
cmd/worker/                     relay outbox → Kafka + consumer group, /metrics, graceful shutdown
internal/bus/                   Producer, Relay, Consumer (retries, DLQ), Stats, интеграционный тест
internal/resilience/            Breaker, Bulkhead и их тесты
internal/store/guard.go         circuit breaker вокруг всех методов Store
migrations/004_outbox.sql       таблица outbox
k8s/                            манифесты (kustomize), kind.yaml
loadtest/k6.js                  сценарии нагрузки
scripts/                        k8s-up, k8s-down, loadtest, plot_timeline.py, chaos
results/sis4/                   chaos_log.txt, compose/, таймлайн и итоги прогона в кластере
docs/SIS2.md, docs/SIS3.md      прошлые этапы
```
