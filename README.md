# SIS #2: Protocol implementation (T9. Image Hosting, metadata)

Image Metadata Service из SIS #1, реализованный на **Go**. Основной протокол **gRPC (HTTP/2 + Protobuf)**, для сравнения есть **REST/JSON baseline**. Реализованы idempotency, таймауты и ретраи, есть замеры latency и payload.

Схема SIS #1 не меняется. Граница **User → API GW** остаётся `REST /v1`. gRPC работает на внутреннем хопе **API GW → Image Metadata Service**. Всё, что добавлено к доске, отмечено синим в `docs/YbrayAlmatSIS2.excalidraw`.

![Схема SIS #1 + SIS #2](docs/YbrayAlmatSIS2_preview.png)

Исходник доски: [`docs/YbrayAlmatSIS2.excalidraw`](docs/YbrayAlmatSIS2.excalidraw), открывается на excalidraw.com через Open.

## Как всё работает

### Архитектура и что из неё реализовано

```mermaid
flowchart LR
    U([User / мобильное приложение]) -->|REST /v1| GW[API GW / LB]
    GW -->|"gRPC: HTTP/2 + protobuf<br/>deadline · retry · idempotency-key"| SVC["Image Metadata Service<br/>Go, stateless x3"]
    GW -.->|"REST/JSON baseline<br/>(для сравнения)"| SVC
    SVC -->|"cache-aside, TTL 1h ± jitter<br/>op timeout 20 ms"| R[(Redis<br/>cache + view counters)]
    SVC -->|"pgx pool 32<br/>statement_timeout 300 ms"| PG[("PostgreSQL 16<br/>images · image_stats<br/>idempotency_keys")]
    SVC -->|"publish job"| Q[[Upload queue]]
    Q --> W[Processing workers]
    W -->|mark READY| PG
    U -->|"PUT bytes по pre-signed URL"| S3[(S3)]
    S3 --> CDN{{CDN}}
    U -->|GET картинки| CDN
    R -.->|"flush счётчиков раз в минуту"| PG

    classDef real fill:#d3f9d8,stroke:#2f9e44
    classDef mock fill:#fff3bf,stroke:#f08c00
    classDef role fill:#e7f5ff,stroke:#1971c2
    class SVC,R,PG,W real
    class Q,S3,CDN mock
    class GW role
```

| Компонент | Статус в репо |
|---|---|
| Image Metadata Service (gRPC + REST baseline) | 🟢 реализован, `cmd/server` |
| PostgreSQL, Redis | 🟢 настоящие, поднимаются в `docker compose` |
| Processing workers | 🟢 реализованы: обработка картинки имитируется паузой 20 мс, варианты (thumb/medium/original) пишутся в БД |
| API GW / LB | 🔵 его роль играют клиенты `cmd/bench` и `cmd/faultdemo`: ставят `x-user-id`, дедлайны, ретраи, Idempotency-Key |
| Upload queue (SQS) | 🟡 мок: очередь внутри процесса с той же семантикой at-least-once |
| S3 + CDN | 🟡 мок: pre-signed URL подписывается HMAC в формате S3, CDN-ссылки генерируются, сами байты не хранятся |

### Загрузка картинки (FR1)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (через API GW)
    participant S as Metadata Service
    participant DB as PostgreSQL
    participant S3 as S3 (mock)
    participant Q as Upload queue (mock)
    participant W as Worker

    C->>S: CreateImage(meta) + Idempotency-Key
    S->>DB: 1 tx: INSERT idempotency_keys + INSERT images (PENDING)
    S-->>C: image_id + pre-signed upload_url
    C->>S3: PUT bytes (мимо API)
    C->>S: CompleteUpload(image_id)
    S->>DB: PENDING → PROCESSING
    S->>Q: publish job
    S-->>C: 202 PROCESSING
    Q->>W: job (at-least-once)
    W->>DB: варианты + PROCESSING → READY
    W->>S: invalidate cache image:{id}
```

### Чтение метаданных (FR2, горячий путь ~2 000 RPS)

```mermaid
sequenceDiagram
    participant C as Client (deadline 300 ms, per try 100 ms)
    participant S as Metadata Service
    participant R as Redis
    participant DB as PostgreSQL

    C->>S: GetImage(id), grpc-timeout передаёт оставшийся дедлайн
    S->>R: GET image:{id} (timeout 20 ms)
    alt cache hit (~90 %)
        R-->>S: image
    else miss или Redis недоступен
        S->>DB: SELECT (singleflight: 1 запрос на ключ)
        DB-->>S: image или not found
        S->>R: SET image:{id} TTL 1h ± jitter (not found → negative cache 60 s)
    end
    S->>R: HINCRBY views (best-effort)
    S-->>C: image + CDN URLs
    Note over R,DB: счётчики просмотров сбрасываются в image_stats раз в минуту
```

### Idempotency: ответ потерялся после commit

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Metadata Service
    participant DB as PostgreSQL

    C->>S: CreateImage, key=K
    S->>DB: 1 tx: INSERT key K + image (id=42), COMMIT
    S--xC: UNAVAILABLE (ответ потерян)
    Note over C: backoff с full jitter, ключ тот же
    C->>S: CreateImage, key=K (retry)
    S->>DB: INSERT key K → ON CONFLICT → SELECT image 42
    S-->>C: 200, image_id=42, idempotent-replayed: true
    Note over C,DB: строка одна, дубликата нет (проверено в cmd/faultdemo)
```

### Решение о ретрае (клиентский interceptor / RoundTripper)

```mermaid
flowchart TD
    A[Вызов упал] --> B{Код retryable?<br/>UNAVAILABLE, RESOURCE_EXHAUSTED,<br/>ABORTED, 502/503/429, per-try timeout}
    B -- нет --> X[Вернуть ошибку]
    B -- да --> C{Метод безопасен<br/>или есть Idempotency-Key?}
    C -- нет --> X
    C -- да --> D{Попыток меньше 3?}
    D -- нет --> X
    D -- да --> E{Есть токен в retry budget?<br/>retries ≤ 10 % вызовов}
    E -- нет --> X
    E -- да --> F{Backoff влезает<br/>в общий дедлайн?}
    F -- нет --> X
    F -- да --> G["Пауза: случайно 0…min(80 ms, 10 ms·2ⁿ)"] --> H[Повторить с тем же ключом]
```

### Жизненный цикл картинки

```mermaid
stateDiagram-v2
    [*] --> PENDING: CreateImage
    PENDING --> PROCESSING: CompleteUpload (повтор = тот же 202)
    PENDING --> EXPIRED: не загружена за 24 ч
    PROCESSING --> READY: worker (только из PROCESSING)
    PROCESSING --> FAILED: ошибка обработки
    READY --> DELETED: DeleteImage (повтор = 204)
    PENDING --> DELETED
    PROCESSING --> DELETED
```

## Почему gRPC

| | gRPC (выбран) | HTTP/2 + JSON | WebSocket |
|---|---|---|---|
| Контракт | `.proto`, кодоген для GW | нет | нет |
| Размер payload | −25…40 % | как у JSON | как у JSON |
| Таймауты | `grpc-timeout` передаётся автоматически | вручную | вручную |
| Коды ошибок → ретраи | стандартные (UNAVAILABLE и т.д.) | HTTP-коды | нет |
| Нужен ли push | — | — | **нет**: CRUD работает как request/response |

## Соответствие API Model из SIS #1

| SIS #1 REST | gRPC RPC |
|---|---|
| `POST /v1/images` → 201 {image_id, upload_url} | `CreateImage` (обязателен `idempotency-key`) |
| `PUT {upload_url}` → байты сразу в S3 | (мимо API, pre-signed URL) |
| `POST /v1/images/{id}/complete` → 202 | `CompleteUpload` |
| `GET /v1/images/{id}` | `GetImage` |
| `PATCH /v1/images/{id}` (If-Match) | `UpdateImage` (`expected_version`) |
| `DELETE /v1/images/{id}` → 204 | `DeleteImage` |
| `GET /v1/users/{id}/images?cursor=` | `ListUserImages` |
| `GET /v1/tags/{tag}/images?cursor=` | `ListTagImages` |

REST baseline (`:8080`) повторяет эти эндпоинты 1:1 и вызывает **тот же** `internal/service`. Поэтому в замерах различается только протокол.

## Idempotency

- **CreateImage**: заголовок `Idempotency-Key` обязателен. Клиент генерирует ключ **один раз на логическую операцию** и повторяет его во всех ретраях. Ключ пишется в `idempotency_keys` **в той же транзакции**, что и строка `images` (`INSERT … ON CONFLICT DO NOTHING`):
  - повтор с тем же телом возвращает оригинальный `image_id`, ответ помечается `idempotent-replayed: true`;
  - повтор с тем же ключом, но другим телом даёт 422 / `INVALID_ARGUMENT`.
- **UpdateImage**: `If-Match: version` → 412 / `FAILED_PRECONDITION`, плюс опциональный Idempotency-Key.
- **CompleteUpload**: идемпотентность через state machine (PENDING → PROCESSING), повторный вызов возвращает тот же 202.
- **DeleteImage**: soft delete, повтор возвращает 204. **Worker** ставит READY только из PROCESSING, поэтому доставка at-least-once безопасна.

## Таймауты

| Хоп | Значение |
|---|---|
| API GW → сервис, чтение | overall 300 мс, per-try 100 мс, передаётся как `grpc-timeout` / `X-Request-Timeout` |
| API GW → сервис, запись | per-try 1 с, overall 3 с |
| Сервер | без дедлайна → 1 с, потолок 5 с, если осталось < 2 мс → fail fast |
| Redis | 20 мс на операцию; при таймауте fallback на PostgreSQL |
| PostgreSQL | `statement_timeout` 300 мс, pool 32, connect 2 с |
| HTTP server | ReadHeader 2 с, Read 5 с, Write 10 с, Idle 90 с |
| gRPC server | keepalive 30 с, MaxConnectionAge 30 мин (ребаланс LB) |

## Ретраи (`internal/resilience`)

- Не больше 3 попыток. Exponential backoff 10 → 20 → 40 мс (cap 80) с **full jitter**.
- Ретраятся только `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `ABORTED`, 502/503/429 и per-try timeout. На 4xx ретраев нет.
- Ретраятся только безопасные RPC или вызовы с Idempotency-Key.
- **Retry budget**: ретраев не больше 10 % от числа вызовов (token bucket). Поэтому при аварии не возникает retry storm.
- Для REST то же самое реализует `RetryTransport`, плюс учитывается `Retry-After`.

## Результаты

Как мерили: MacBook Pro + Docker Desktop, сервис, PostgreSQL 16, Redis 7 и генератор нагрузки работают контейнерами на одной машине (`docker compose run --rm bench`). В базе 20 000 изображений у 1 000 пользователей. Нагрузка open-loop с постоянным RPS (latency считается от запланированного момента отправки), 64 воркера, 10 с × 3 повтора, в таблице медианы. Размеры body и wire взяты из первого повтора, где данные у обоих протоколов одинаковые. Сырые данные лежат в `results/`.

| Сценарий | RPS | REST p50/p95/p99, мс | gRPC p50/p95/p99, мс | body, B REST→gRPC | wire B/call REST→gRPC |
|---|---|---|---|---|---|
| GET image | 500 | 1.72 / 5.22 / 8.61 | 1.61 / 3.65 / 5.82 | 919 → 554 (−40 %) | 1156 → 734 (−37 %) |
| GET image | 2000 | 0.99 / 2.55 / 3.12 | 1.05 / 2.62 / 3.16 | 919 → 554 (−40 %) | 1182 → 719 (−39 %) |
| LIST user (20) | 200 | 2.52 / 6.05 / 9.09 | 2.35 / 6.38 / 10.06 | 18439 → 11218 (−39 %) | 18727 → 11400 (−39 %) |
| LIST user (20) | 500 | 1.67 / 3.64 / 4.99 | 1.75 / 3.16 / 4.42 | 18440 → 11220 (−39 %) | 18657 → 11401 (−39 %) |
| CREATE | 50 | 5.01 / 12.21 / 17.73 | 5.11 / 13.98 / 19.09 | 446 → 333 (−25 %) | 1158 → 779 (−33 %) |
| CREATE | 200 | 2.77 / 5.91 / 11.84 | 2.77 / 6.58 / 11.44 | 446 → 333 (−25 %) | 1157 → 776 (−33 %) |

**Пропускная способность** (closed loop, 32 воркера):

- GET: REST 41 192 rps, gRPC 36 075 rps. REST быстрее на 14 % и выиграл во всех 3 повторах. Ответ маленький (~550 B) и берётся из кеша, поэтому стандартный `net/http` обходится дешевле, чем фрейминг gRPC.
- LIST: REST 11 415 rps, gRPC 11 872 rps. gRPC быстрее на 4 % и выиграл во всех 3 повторах, p99 8.5 → 7.6 мс.

**Прогрев.** Первый повтор, сразу после засева 20 000 строк, дал всплески хвостов (p99 до ~400 мс) и около 1 % таймаутов на **обоих** протоколах, причём в разных сценариях. Это эффект базы после массовой вставки (autovacuum, checkpoint), а не протокола. Повторы 2 и 3 чистые, поэтому в таблице медианы.

**Только сериализация** (`go test -bench`, мерили на облачной VM, `results/codec_bench.txt`):

- Image: 851 → 478 B (−44 %), encode в 2.7× быстрее, decode в 7.6× быстрее.
- List(20): 17.1 → 9.6 KB, decode в 6.8× быстрее.

**Fault injection** (10 % UNAVAILABLE + 20 % ответов теряется после commit, 500 загрузок на клиента):

| Клиент | ok | fail | attempts | rows | dup | lost |
|---|---|---|---|---|---|---|
| A: ключ на операцию + ретраи | 491 | 9 | 661 | 499 | **0** | 1 |
| B: новый ключ на попытку | 488 | 12 | 706 | 626 | **126** | 0 |
| C: без ретраев | 359 | 141 | 500 | 451 | 0 | **49** |

У клиента A нет ни одного дубликата. Одна операция не прошла даже после всех ретраев, но клиент получил ошибку и может повторить её с тем же ключом, так что потеря не тихая. У клиента C 92 записи прошли, хотя клиент считает их неудачными, а 49 загрузок потеряны.

### Выводы и bottleneck

1. По байтам gRPC стабильно выигрывает **33–40 %**: protobuf плюс HPACK-сжатие заголовков. Это меньше трафика между GW и сервисом.
2. На целевой нагрузке (2 000 RPS чтений, 50–200 RPS записей) latency **одинаковая**: разница p50 в пределах ~0.15 мс, основное время уходит на хоп в Redis/DB. Оба варианта укладываются в p99 < 100 мс с большим запасом (худший медианный p99 = 19 мс).
3. По пропускной способности на списках gRPC быстрее на 4 %, а на маленьких закешированных GET быстрее REST (+14 %). gRPC окупается на больших ответах и в реальной сети, но не на ответах в 500 байт.
4. JSON decode примерно в 7 раз медленнее protobuf, но в этом сервисе сериализация занимает малую долю CPU на запрос.
5. На одном ноутбуке получилось 36–41K GET rps и 11–12K LIST rps, это намного больше NFR (2 000 RPS). Следующий bottleneck: list-запросы в PostgreSQL. Это задача для SIS #3 (индексы, реплики) и SIS #4 (кеш списков, scale-out).

## Запуск (нужен только Docker Desktop)

```bash
docker compose up -d --build                         # postgres + redis + сервис (gRPC :9090, REST :8080)
docker compose run --rm test                         # go test ./... в контейнере golang:1.24
docker compose run --rm bench                        # gRPC vs REST -> results/bench_results.json, bench_log.txt
docker compose --profile faults run --rm faultdemo   # fault injection -> results/fault_results.json
docker compose --profile tools --profile faults down -v   # остановить всё и стереть БД
```

То же короче через `make`: `make up`, `make test`, `make bench`, `make faults`, `make codec`, `make down`.
Bench и faultdemo сами дожидаются, пока сервис станет healthy (`/server -healthcheck`), а результаты пишут в `results/` на хосте.

Проверить вручную (REST и gRPC):

```bash
curl -s -XPOST localhost:8080/v1/images -H 'X-User-Id: 1' -H 'Idempotency-Key: k1' \
  -d '{"title":"cat","content_type":"image/jpeg","size_bytes":1000,"tags":["cats"]}'
grpcurl -plaintext -H 'x-user-id: 1' -d '{"image_id":1}' \
  localhost:9090 imagemeta.v1.ImageMetadataService/GetImage
```

Без Docker (нужен Go 1.24): `go run ./cmd/server -store=memory -cache=memory`, `make local-test`.

## Структура

```
proto/imagemeta/v1/      контракт ImageMetadataService
gen/                     сгенерированный код (buf generate)
cmd/server               gRPC :9090 + REST baseline :8080
cmd/bench                нагрузочный тест (latency, payload, wire bytes)
cmd/faultdemo            демо idempotency при отказах
internal/service         бизнес-логика (общая для обоих API)
internal/store           PostgreSQL (pgx) | in-memory
internal/cache           Redis cache-aside, negative cache, счётчик просмотров
internal/resilience      ретраи, budget, дедлайны, fault injection
internal/queue           upload queue + workers (адаптер SQS; Kafka появится в SIS #4)
internal/storage         pre-signed S3 URL, CDN URL
migrations/              схема БД
docs/                    Excalidraw-доска SIS #1 + SIS #2 и PNG-превью
results/                 сырые результаты замеров
```

Ограничения: S3 pre-signer заменён HMAC-заглушкой того же формата (интерфейс тот же, что у `aws-sdk-go-v2` PresignClient), очередь работает внутри процесса (как SQS, at-least-once). Обе части выходят за рамки SIS #2, Kafka будет в SIS #4.
