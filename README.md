# SIS #2: Protocol implementation (T9. Image Hosting, metadata)

Image Metadata Service из SIS #1, реализованный на **Go**. Основной протокол **gRPC (HTTP/2 + Protobuf)**, для сравнения есть **REST/JSON baseline**. Реализованы idempotency, таймауты и ретраи, есть замеры latency и payload.

Схема SIS #1 не меняется. Граница **User → API GW** остаётся `REST /v1`. gRPC работает на внутреннем хопе **API GW → Image Metadata Service**. Всё, что добавлено к доске, отмечено синим в `docs/YbrayAlmatSIS2.excalidraw`.

```
User ──REST /v1──► API GW / LB ──gRPC (HTTP/2, protobuf)──► Image Metadata Service ──► Redis (cache + counters)
                                                                │                 └──► PostgreSQL (+ idempotency_keys)
                                                                └──► Upload queue ──► Processing Workers ──► S3 / CDN
```

## Почему gRPC

| | gRPC (выбран) | HTTP/2 + JSON | WebSocket |
|---|---|---|---|
| Контракт | `.proto`, кодоген для GW | нет | нет |
| Размер payload | −38…47 % | как у JSON | как у JSON |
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

Как мерили: PostgreSQL 16 + Redis 7, 20 000 изображений у 1 000 пользователей, loopback, 2 vCPU (сервер, БД и генератор нагрузки на одной VM). Нагрузка open-loop с постоянным RPS (latency считается от запланированного момента отправки), 64 воркера, 10 с × 3 повтора, в таблице медианы. Сырые данные лежат в `results/`.

| Сценарий | RPS | REST p50/p95/p99, мс | gRPC p50/p95/p99, мс | body, B REST→gRPC | wire B/call REST→gRPC |
|---|---|---|---|---|---|
| GET image | 500 | 1.14 / 2.06 / 5.13 | 1.28 / 2.83 / 5.08 | 924 → 554 (−40 %) | 1193 → 735 (−38 %) |
| GET image | 2000 | 1.05 / 3.49 / 9.74 | 1.27 / 3.83 / 8.12 | 924 → 554 (−40 %) | 1193 → 724 (−39 %) |
| LIST user (20) | 200 | 2.08 / 4.13 / 7.43 | 2.12 / 3.86 / 6.83 | 18539 → 11211 (−40 %) | 18830 → 11394 (−39 %) |
| LIST user (20) | 500 | 2.18 / 5.63 / 10.82 | 2.35 / 6.29 / 11.87 | 18539 → 11219 (−39 %) | 18830 → 11400 (−39 %) |
| CREATE | 50 | 3.01 / 4.93 / 7.49 | 3.06 / 6.00 / 10.63 | 446 → 333 (−25 %) | 1161 → 778 (−33 %) |
| CREATE | 200 | 2.71 / 10.00 / 27.39 | 2.79 / 5.32 / 10.06 | 446 → 333 (−25 %) | 1160 → 777 (−33 %) |

**Пропускная способность** (closed loop, 32 воркера): GET у REST 7 200 rps, у gRPC 6 800 rps; в пределах шума между прогонами (6.1–7.3K у обоих) это одинаково. LIST у REST 1 503 rps, у gRPC 1 702 rps (+13 %, gRPC выигрывал во всех 3 прогонах), p99 67 → 50 мс.

**Только сериализация** (`go test -bench`):

- Image: 851 → 478 B (−44 %), encode в 2.7× быстрее, decode в 7.6× быстрее.
- List(20): 17.1 → 9.6 KB, decode в 6.8× быстрее.

**Fault injection** (10 % UNAVAILABLE + 20 % ответов теряется после commit, 500 загрузок на клиента):

| Клиент | ok | fail | attempts | rows | dup | lost |
|---|---|---|---|---|---|---|
| A: ключ на операцию + ретраи | 495 | 5 | 642 | **500** | **0** | **0** |
| B: новый ключ на попытку | 484 | 16 | 713 | 626 | **126** | 0 |
| C: без ретраев | 368 | 132 | 500 | 451 | 0 | **49** |

### Выводы и bottleneck

1. По байтам gRPC стабильно выигрывает **38–47 %**: protobuf плюс HPACK-сжатие заголовков.
2. По CPU JSON decode медленнее примерно в 7 раз. На списках из 20 элементов gRPC даёт +13 % throughput и примерно на 25 % меньший p99 при насыщении.
3. На целевой нагрузке (2 000 RPS чтений) latency **одинаковая** в пределах ~0.3 мс p50. На loopback доминирует хоп в Redis/DB, а не протокол. Оба варианта укладываются в p99 < 100 мс с большим запасом.
4. На маленьких закешированных GET (~550 B) выигрыша по latency нет. gRPC окупается на больших ответах и в реальной сети между AZ.
5. Следующий bottleneck: list-запросы в PostgreSQL (~1.5–1.8K rps на 2 vCPU). Это задача для SIS #3 (индексы, реплики) и SIS #4 (кеш и scale-out).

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
