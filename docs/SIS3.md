# SIS #3: Database tuning (T9. Image Hosting, metadata)

Продолжение SIS #1 и SIS #2 (тот же Image Metadata Service на Go, описание SIS #2 лежит в [`docs/SIS2.md`](SIS2.md), SIS #4 в корневом [`README.md`](../README.md)). В SIS #3 настраиваем PostgreSQL под нагрузку из SIS #1:

1. Спроектировали схему и индексы под реальные запросы, проверили каждый запрос через `EXPLAIN (ANALYZE, BUFFERS)`.
2. Применили партиционирование там, где оно даёт выигрыш (`idempotency_keys`, по дням).
3. Подняли read replica (streaming replication) и развели запросы между primary и репликой.
4. Поставили PgBouncer (transaction pooling) между сервисом и базой.
5. Сделали бенчмарк «до / после» с p50 / p95 / p99 и объяснили, откуда взялся каждый выигрыш.

**«До»** здесь означает ровно то, что было сдано в SIS #2: схема `001_init.sql`, один primary, у каждого инстанса сервиса свой pgx-пул на 32 соединения. Код «до» скопирован в [`cmd/dbbench/sis2/store.go`](../cmd/dbbench/sis2/store.go): SQL и логика те же, добавлен только прогрев пула для бенчмарка. Так бенчмарк гоняет старый и новый код на одинаковых данных.

## Что сделано и где это лежит

| Что | Где |
|---|---|
| Миграции с версиями (`schema_migrations`, advisory lock, каждая в своей транзакции) | `migrations/`, `internal/store/postgres.go` (`MigrateTo`) |
| Лента тегов `image_tags` + триггер синхронизации, удалён GIN | `migrations/002_sis3_tuning.sql` |
| `image_stats`: `fillfactor = 70` (HOT-апдейты), flush пачками по 500 id в порядке id | `002_sis3_tuning.sql`, `003_db_settings.sql`, `store.AddViews` |
| Партиционирование `idempotency_keys` по дням, создание и удаление партиций | `002_sis3_tuning.sql` (`idem_maintain`), `store.MaintainPartitions`, горутина в `cmd/server` |
| Настройки планировщика на уровне БД: `jit=off`, `random_page_cost=1.1`, `work_mem=16MB`, `effective_io_concurrency=200` | `migrations/003_db_settings.sql` |
| CreateImage за меньшее число round trip'ов (CTE + batch) | `store.CreateImage` |
| Read replica (pg_basebackup + слот репликации) | `docker/postgres/`, `docker-compose.yml` (`postgres-replica`) |
| Маршрутизация чтений: что идёт на primary, что на реплику | `store.ListByOwner`, `store.ListByTag` |
| PgBouncer, transaction mode, prepared statements, проброс `statement_timeout` | `docker/pgbouncer/pgbouncer.ini` |
| Таймаут запроса не убивает соединение: cancel request вместо close, `ROLLBACK` с отдельным context | `store.NewPostgres` (`CancelRequestContextWatcherHandler`), `rollback()` |
| Бенчмарк: сид 1M картинок, EXPLAIN, before/after, p50/p95/p99 | `cmd/dbbench/` |
| Интеграционные тесты на настоящем PostgreSQL | `internal/store/postgres_test.go` |
| Все сырые результаты | `results/sis3/` |

## Архитектура после SIS #3

```mermaid
flowchart LR
    GW[API GW] -->|gRPC| SVC["Image Metadata Service<br/>x3, pgx pool 32 на инстанс"]
    SVC --> R[(Redis<br/>cache + view counters)]
    SVC -->|"imagehost (rw)"| B{{"PgBouncer<br/>transaction mode<br/>16 server conns на БД"}}
    SVC -->|"imagehost_ro (ro)"| B
    B -->|"writes, GetImage,<br/>своя галерея владельца"| P[("PostgreSQL 16 primary<br/>images · image_tags · image_stats<br/>idempotency_keys (по дням)")]
    B -->|"чужие галереи,<br/>лента тега"| RR[("PostgreSQL 16 replica<br/>hot standby")]
    P ==>|"streaming replication<br/>слот replica1"| RR
    R -.->|"flush счётчиков<br/>пачками по 500"| SVC

    classDef new fill:#e7f5ff,stroke:#1971c2
    class B,RR new
```

Синим отмечено то, что добавилось в SIS #3. Сервис по-прежнему держит свой pgx-пул, но ходит не в PostgreSQL напрямую, а в PgBouncer. Тот держит не больше 16 (+4 резерв) настоящих соединений на базу, сколько бы инстансов сервиса ни было.

## Нагрузка, под которую тюним

Из SIS #1: ~2 000 RPS чтений метаданных, 50 RPS загрузок в пике, 20M файлов, p99 < 100 мс. Redis отдаёт ~90 % чтений по id, поэтому до базы доходит меньше. Списки (галерея пользователя, лента тега) в SIS #2 не кешируются, их кеш появится в SIS #4.

| Операция | Запрос к БД | RPS до БД (x1) | Где выполняется после SIS #3 |
|---|---|---|---|
| GetImage (промах кеша) | `images` по PK + `image_stats` по PK | 200 | primary (strong per image, NFR 6) |
| Галерея пользователя | `images` по `(owner_id, created_at, image_id)`, keyset | 100 | чужая: реплика; своя: primary (read-your-writes) |
| Лента тега | `image_tags` по `(tag, created_at, image_id)`, keyset | 50 | реплика |
| CreateImage | idempotency lookup + `INSERT images/image_stats/idempotency_keys` | 50 | primary |
| Complete + worker | `PENDING → PROCESSING → READY` | 50 + 50 | primary |
| Flush счётчиков | `UPDATE image_stats ... FROM unnest(...)` | раз в минуту, 10–20k id | primary |
| Очистка ключей идемпотентности | раньше `DELETE`, теперь `DROP` партиции | раз в час | primary |

Данные для замеров: **1 000 000 картинок у 20 000 пользователей** (`cmd/dbbench/seed.sql`). Распределения скошенные, как в жизни: у самого активного пользователя 37 тыс. картинок, самый популярный тег `nature` стоит на 230 тыс. картинок, `cats` на 58 тыс., хвостовые теги на 2–4 тыс. 92 % картинок в статусе READY, 80 % публичные.

## Схема и индексы

```mermaid
erDiagram
    images ||--|| image_stats : "1:1, view_count"
    images ||--o{ image_tags : "только READY + PUBLIC (триггер)"
    images {
        bigint image_id PK
        char10 public_id UK
        bigint owner_id
        image_status status
        image_privacy privacy
        text_array tags
        timestamptz created_at
        bigint version
    }
    image_tags {
        text tag PK
        timestamptz created_at PK
        bigint image_id PK
    }
    image_stats {
        bigint image_id PK
        bigint view_count "fillfactor 70"
    }
    idempotency_keys {
        bigint owner_id PK
        varchar idem_key PK
        timestamptz created_at PK "partition key, RANGE по дням"
        bytea request_hash
        bigint resource_id
    }
```

| Индекс | Запрос, который он обслуживает | Решение в SIS #3 |
|---|---|---|
| `images_pkey (image_id)` | GetImage, join из списков | оставили |
| `images_public_id_key (public_id)` | share-ссылка | оставили |
| `images_owner_created_idx (owner_id, created_at DESC, image_id DESC) WHERE status <> 'DELETED'` | галерея пользователя, keyset | оставили: план и так `Index Scan` + `LIMIT 20`, ~0.1 мс (EXPLAIN 02, 03) |
| `images_pending_idx (created_at) WHERE status = 'PENDING'` | GC незагруженных за 24 ч | оставили |
| `images_tags_gin (tags) GIN` | лента тега | **удалили**: GIN не умеет отдавать строки в порядке `created_at`, поэтому для популярного тега Postgres собирал все совпадения и сортировал их |
| `image_tags_pkey (tag, created_at, image_id)` | лента тега, keyset | **новая таблица**: одна строка на пару (тег, картинка), только для READY + PUBLIC |
| `image_stats_pkey (image_id)` | flush счётчиков, join | оставили, но таблица теперь с `fillfactor = 70` |
| `idempotency_keys_pYYYYMMDD_pkey (owner_id, idem_key, created_at)` | поиск ключа в CreateImage | PK каждой дневной партиции |

### Почему лента тега стала отдельной таблицей

Запрос «последние 20 публичных картинок с тегом X» — это top-N по `created_at` внутри тега. С GIN по `text[]` порядок получить нельзя: Postgres находит все 230 тыс. строк с `nature`, читает их из heap (на 1M строк это 93 тыс. страниц), выкидывает не-READY и не-PUBLIC, сортирует (сортировка уходит на диск) и только потом берёт 20. B-tree по массиву тоже не поможет. Поэтому теги развёрнуты в `image_tags(tag, created_at, image_id)`: первая страница ленты читается как `Index Only Scan Backward` ровно по 20 записям индекса.

Таблицу синхронизирует триггер `images_sync_tags` в той же транзакции, что и изменение картинки: строки появляются при переходе в READY + PUBLIC и исчезают при смене тегов, приватности, удалении. Если менялся только title, триггер сразу выходит. Поэтому лента не может разойтись с `images`, и код сервиса про неё не знает. Это проверяют тесты `TestTagFeedFollowsImageState` и `TestTagFeedPagination`.

Цена такого решения: каждая картинка даёт 1–4 строки в `image_tags` (1.8M строк, 182 MB на 1M картинок), а переход в READY стоит на 1–4 `INSERT` дороже. В обмен ушёл GIN, который сам был дорогим на запись.

## EXPLAIN ANALYZE: до и после

Каждый запрос прогоняется один раз для прогрева и затем через `EXPLAIN (ANALYZE, BUFFERS, SETTINGS)` на обеих базах. Полные планы лежат в [`results/sis3/explain/`](../results/sis3/explain/) (`NN_name.before.txt` / `NN_name.after.txt`), сводка в [`SUMMARY.md`](../results/sis3/explain/SUMMARY.md).

| # | Запрос | До: план | До, мс | После: план | После, мс | Буферы до → после |
|---|---|---|---|---|---|---|
| 01 | GetImage по PK (промах кеша) | Index Scan `images_pkey` | 0.062 | Index Scan `images_pkey` | 0.062 | 8 → 8 |
| 02 | Галерея самого активного пользователя (37k картинок), чужой взгляд, стр. 1 | Index Scan `images_owner_created_idx` | 0.137 | Index Scan `images_owner_created_idx` | 0.265 | 105 → 105 |
| 03 | Та же галерея, глубокая страница (курсор 200 дней назад) | Index Scan `images_owner_created_idx` | 0.111 | Index Scan `images_owner_created_idx` | 0.111 | 104 → 104 |
| 04 | Лента самого популярного тега `nature` (230k), стр. 1 | Bitmap Index Scan (GIN) → Parallel Bitmap Heap Scan → Sort | 1 392 | Index Only Scan Backward `image_tags_pkey` | 0.185 | 94 896 → 164 |
| 05 | Лента `nature`, глубокая страница (курсор 200 дней назад) | Bitmap Index Scan (GIN) → Parallel Bitmap Heap Scan → Sort | 1 294 | Index Only Scan Backward `image_tags_pkey` | 0.302 | 94 957 → 164 |
| 06 | Лента среднего тега `cats` (58k), стр. 1 | Bitmap Index Scan (GIN) → Parallel Bitmap Heap Scan → Sort | 323 | Index Only Scan Backward `image_tags_pkey` | 0.236 | 46 860 → 164 |
| 07 | Лента хвостового тега `tag200` (~3.8k), стр. 1 | Bitmap Index Scan (GIN) → Parallel Bitmap Heap Scan → Sort | 75.1 | Index Only Scan Backward `image_tags_pkey` | 0.247 | 3 836 → 164 |
| 08 | Поиск ключа идемпотентности в CreateImage | Index Scan `idempotency_keys_pkey` | 0.026 | Index Scan, 2 из 9 партиций | 0.045 | 4 → 7 |
| 09 | Flush 5 000 счётчиков одним UPDATE (откатывается) | Index Scan `image_stats_pkey` | 5 178 | Index Scan `image_stats_pkey` | 775 | 63 265 → 38 685 |

Время 09 сильно зависит от того, лежат ли страницы `image_stats` в кеше (в плане «до» 3 с из 5 ушли на чтение с диска). Аккуратный замер flush сделан отдельно, в разделе про fillfactor. Разница 02 (0.14 → 0.27 мс) — шум: план и число буферов те же.

Самый показательный план (04, лента `nature`). До:

```
Limit (actual time=1337.545..1385.098 rows=20)
  Buffers: shared hit=200 read=93272, temp read=1424 written=16219
  -> Gather Merge -> Sort (Sort Method: external merge  Disk: 41488kB)
     -> Parallel Bitmap Heap Scan on images (rows=56444 loops=3)
          Recheck Cond: (tags @> '{nature}')   Rows Removed by Index Recheck: 82953
          Heap Blocks: exact=20238 lossy=9469
          -> Bitmap Index Scan on images_tags_gin (rows=230303)
JIT: Functions: 24 ... Total 72.495 ms
Execution Time: 1392.293 ms
```

После:

```
Limit (actual time=0.086..0.150 rows=20)
  Buffers: shared hit=164
  -> Nested Loop Left Join
     -> Nested Loop
        -> Index Only Scan Backward using image_tags_pkey on image_tags t (rows=20)
             Index Cond: (tag = 'nature')   Heap Fetches: 0
        -> Index Scan using images_pkey on images i (rows=1 loops=20)
     -> Index Scan using image_stats_pkey on image_stats s (rows=1 loops=20)
Settings: jit = 'off', random_page_cost = '1.1', work_mem = '16MB', ...
Execution Time: 0.185 ms
```

Что видно по планам:

- **До:** время растёт вместе с популярностью тега: 75 мс на хвостовом, 323 мс на `cats`, 1.4 с на `nature`. Глубокая страница (05) стоит столько же, сколько первая, потому что сортируется всё множество. `lossy=9469` означает, что bitmap не влез в `work_mem` 4 MB и Postgres перепроверял целые страницы. Сортировка ушла на диск (41 MB). Сверху JIT добавил 72 мс на компиляцию: стоимость плана перевалила за `jit_above_cost`.
- **После:** время не зависит от тега и глубины страницы, ~0.2 мс и 164 буфера. Это 20 записей индекса плюс по 2 PK-lookup'а на строку.
- **Запросы 01–03** (GetImage и галерея) уже были оптимальны в SIS #2: `Index Scan` по PK и по частичному индексу с `LIMIT`. Их не трогали, планы совпадают.
- **08**, поиск ключа идемпотентности, после партиционирования смотрит в 2 партиции вместо 1 таблицы (`Subplans Removed: 7`, лишние партиции отсечены на старте выполнения). Это 0.026 → 0.045 мс, честная цена партиционирования (о выигрыше ниже).

## Партиционирование: `idempotency_keys`, RANGE по дням

**Почему именно эта таблица.** У `idempotency_keys` доступ полностью определяется временем: ключ живёт 24 часа, потом его надо удалить. В пике это 50 RPS × 86 400 = 4.3M строк в сутки, и все они удаляются через сутки. В SIS #2 очистка делалась `DELETE ... WHERE created_at < now() - 24h`. Партиции по дням превращают её в `DROP TABLE` вчерашней партиции.

**Как устроено.**

```mermaid
gantt
    dateFormat  YYYY-MM-DD
    axisFormat  %d.%m
    section idempotency_keys
    p20261124 (удаляется: старше вчера)   :crit, 2026-11-24, 1d
    p20261126 (вчера, ключи ещё живы)      :active, 2026-11-26, 1d
    p20261127 (сегодня, сюда пишем)        :active, 2026-11-27, 1d
    p20261128..p20261204 (созданы заранее) :2026-11-28, 7d
```

- Партиции дневные, границы по UTC. `idem_maintain()` создаёт партиции на 7 дней вперёд. Сервер вызывает `store.MaintainPartitions` при старте и раз в час (`-partition-maint`). Истёкшие партиции удаляются через `DETACH PARTITION ... CONCURRENTLY` + `DROP TABLE`: родительская таблица не берётся в `ACCESS EXCLUSIVE`, вставки в неё не блокируются. Если detach прервался, на следующем запуске он доводится через `FINALIZE`.
- В PK партиционированной таблицы обязан входить ключ партиционирования, поэтому уникальность `(owner_id, idem_key)` между партициями (например, ретрай ровно через полночь) PK больше не гарантирует. Её гарантирует `pg_advisory_xact_lock(hash(owner_id, idem_key))` в той же транзакции: lock и lookup уходят одним batch'ем за один round trip, конкурирующие ретраи одного ключа выполняются строго по очереди. Тест `TestCreateIdempotentAndConcurrent` запускает 16 параллельных ретраев с одним ключом и проверяет, что создаётся ровно одна картинка.
- Lookup ограничен `created_at > now() - 24h AND created_at < now() + 1h`, поэтому Postgres отсекает все партиции, кроме вчерашней и сегодняшней.
- Миграция `002` переносит живые ключи из старой таблицы в новую и проверена тестом `TestMigrationFromSIS2Schema`.

**Результат** ([`results/sis3/purge.json`](../results/sis3/purge.json)): 1M просроченных ключей + 100k живых, во время очистки идёт поток CreateImage 100 RPS.

| | До: `DELETE ... WHERE created_at < now() - 24h` | После: `DETACH ... CONCURRENTLY` + `DROP` партиции |
|---|---|---|
| Время очистки 1M ключей | **8.7 с** | **163 мс** |
| WAL за время очистки (уходит и на реплику) | 109 MB | 0.1 MB |
| Размер таблицы до → после | 197 → 199 MB (место не возвращается) | 181 → 18 MB |
| Мёртвых строк после (работа для autovacuum) | 1 003 269 | 0 |
| CreateImage p50 / p95 / p99, мс, до очистки | 3.4 / 7.2 / 125.1 (n=1502) | 2.8 / 5.7 / 16.4 (n=1501) |
| CreateImage p50 / p95 / p99, мс, во время очистки | 4.2 / 99.2 / 222.9 (n=870, ошибок 2) | 10.8 / 58.3 / 58.3 (n=16) |
| CreateImage p50 / p95 / p99, мс, после очистки | 3.1 / 6.2 / 28.2 (n=1626) | 2.8 / 6.3 / 18.2 (n=2483) |

**Почему не партиционировали `images`.** По расчёту SIS #1 метаданные 20M картинок занимают ~26 GB, это один узел. К `images` ходят по PK, по владельцу и по тегу, а не по диапазону времени, и TTL у картинок нет. Ключ партиционирования должен входить в PK. При партициях по `created_at` GetImage по `image_id` проверял бы все партиции, при HASH по `owner_id` то же самое было бы с GetImage и лентой тега. Отсекать было бы нечего, а планирование стало бы дороже. SIS #1 уже зафиксировал, что делить `images` имеет смысл после ~1–2 TB, и делить шардированием по `owner_id`.

## `image_stats`: fillfactor и HOT-апдейты

Flush счётчиков просмотров раз в минуту обновляет `view_count` у десятков тысяч строк. При `fillfactor = 100` страницы забиты под завязку, новая версия строки не помещается на ту же страницу. Тогда Postgres кладёт её на другую страницу и вставляет новую запись в `image_stats_pkey`: это non-HOT update. При `fillfactor = 70` на каждой странице остаётся 30 % места, новая версия ложится рядом, индекс не трогается (HOT update), а старые версии чистятся прямо при чтении страницы.

Flush в SIS #3 ещё и режется на пачки по 500 id, отсортированные по `image_id`. Каждая пачка укладывается в `statement_timeout` 300 мс, а одинаковый порядок блокировок не даёт двум инстансам сервиса попасть в deadlock, если их flush пересёкся.

| 15 flush × 20 000 случайных id | До: fillfactor 100, один UPDATE | После: fillfactor 70, пачки по 500 |
|---|---|---|
| HOT-апдейтов | 29 из 300 000 (**0 %**) | 299 957 из 300 000 (**99.9 %**) |
| Рост индекса `image_stats_pkey` | 22.5 → 44.9 MB (×2.0) | 22.5 → 22.5 MB (не вырос) |
| Рост таблицы | 44.5 → 57.8 MB (+30 %) | 63.5 → 63.5 MB (0 %) |
| Время одного flush, p50 | 294 мс | 159 мс |

В SIS #2 у этого был побочный эффект, который всплыл только на 1M строк: один `UPDATE` на 5 000+ строк не укладывается в `statement_timeout` 300 мс. В смешанном прогоне S0 ниже **все** flush'и падали по таймауту, то есть счётчики просмотров молча терялись.

## Read replica

Поднимается в `docker compose` автоматически: `postgres-replica` при первом старте сам создаёт на primary роль `replicator` (если её нет, это работает и на старом volume из SIS #2), делает `pg_basebackup -R -C -S replica1` и дальше работает как hot standby со слотом репликации (WAL не удалится, пока реплика его не забрала) и `hot_standby_feedback = on` (долгие чтения на реплике не отменяются из-за VACUUM на primary).

Какие запросы куда идут, решает `internal/store`:

| Запрос | Куда | Почему |
|---|---|---|
| Все записи, `MarkReady`, flush | primary | — |
| GetImage | primary | SIS #1 NFR 6: strong consistency per image. После PATCH клиент должен сразу увидеть новую версию, и `If-Match` сравнивается с актуальной `version` |
| Своя галерея (`viewer == owner`) | primary | read-your-writes: пользователь загрузил фото и сразу открыл свою галерею. На реплике его может ещё не быть |
| Чужая галерея, лента тега | реплика | eventual consistency допустима, лаг измеряется миллисекундами (см. ниже) |

Лаг репликации (`pg_stat_replication.replay_lag`, максимум за прогон из 3 повторов): S2 x1: 1 232 мс, S2 x2: 184 мс, S3 x1: 13 мс, S3 x2: 231 мс. Выброс в 1.2 с совпал с просадкой стенда. Для ленты тега и чужой галереи такая задержка незаметна, поэтому эти запросы можно отдавать реплике.

## Connection pooling: PgBouncer

`docker/pgbouncer/pgbouncer.ini`:

- `pool_mode = transaction`: серверное соединение выдаётся на одну транзакцию, а не на всё время жизни клиента. Сессионного состояния сервис не держит, advisory lock транзакционный (`pg_advisory_xact_lock`), поэтому transaction mode безопасен.
- `default_pool_size = 16`, `reserve_pool_size = 4`: максимум 20 backend'ов на базу при любом числе инстансов сервиса.
- `max_prepared_statements = 500`: PgBouncer ≥ 1.21 сам переносит prepared statements между серверными соединениями, поэтому pgx работает в своём обычном режиме с кешем statement'ов.
- `track_extra_parameters = statement_timeout, idle_in_transaction_session_timeout`: таймауты, которые сервис передаёт в startup-параметрах, применяются и через PgBouncer (проверено: `SHOW statement_timeout` = `300ms`, `pg_sleep(1)` отменяется).
- Для реплики отдельный алиас `imagehost_ro`, сервис получает его в `DATABASE_REPLICA_URL`.

**Найденная проблема и исправление.** Первые прогоны S3 разваливались под нагрузкой, которую S1 и S2 держали спокойно. Сырые логи этих прогонов сохранены в [`results/sis3/run2_before_cancel_fix/`](../results/sis3/run2_before_cancel_fix/) и [`results/sis3/run3_before_rollback_fix/`](../results/sis3/run3_before_rollback_fix/). За прогоны S3 и pool в логах PgBouncer набралось ~80 тыс. логинов и 11.6 тыс. строк `closing because: client disconnect while server was not ready`. То есть клиенты закрывали соединения посреди запроса. PgBouncer не может вернуть в пул серверное соединение, на котором ещё идёт запрос, поэтому закрывал и его, и открывал новое к PostgreSQL (fork + SCRAM). На primary с 1 CPU это добавляло нагрузки, таймаутов становилось ещё больше, и система входила в петлю, из которой сама не выходила.

Соединения убивались в двух местах, оба исправлены в `internal/store`:

1. Когда context запроса истекал, pgx по умолчанию **закрывал соединение**. Теперь в `NewPostgres` стоит `pgconn.CancelRequestContextWatcherHandler`: pgx отправляет серверу cancel request, Postgres отменяет запрос, соединение остаётся живым и возвращается в пул. Клиентский таймаут теперь на 50 мс длиннее `statement_timeout`, так что обычно запрос первым отменяет сам сервер и cancel request вообще не нужен.
2. `defer tx.Rollback(ctx)` вызывался с тем же, уже истёкшим context. `ROLLBACK` не отправлялся, соединение оставалось внутри транзакции, и pgxpool его уничтожал. Теперь откат идёт с отдельным context на 1 с (`rollback()` через `context.WithoutCancel`).

После этих двух правок за весь прогон S3 было 312 логинов (192 из них — прогрев пулов) и 59 разорванных серверных соединений вместо 11.6 тыс. Все замеры S1–S3 ниже сделаны уже с этими правками.

| Конфигурация | Клиентских соединений | Открылось | Backends на primary (макс.) | Пропускная способность, ops/s | Ошибки | p50 / p95 / p99 GetImage, мс |
|---|---|---|---|---|---|---|
| 5 инстансов, напрямую (pgx-пул на инстанс) | 160 | 160 | 176 | 2910 | 0.5 % | 27.5 / 91.0 / 143.6 |
| 5 инстансов, через PgBouncer | 160 | 160 | 16 | 3903 | 0.0 % | 37.1 / 81.7 / 114.8 |
| 10 инстансов, напрямую (pgx-пул на инстанс) | 320 | 183 (`too many clients`) | 199 | 2499 | 18.3 % | 6.9 / 310.6 / 456.4 |
| 10 инстансов, через PgBouncer | 320 | 320 | 16 | 3832 | 0.0 % | 75.4 / 164.4 / 220.4 |

## Бенчмарк до / после

### Методика

- Стенд: облачная VM, 2 vCPU, 7 GB RAM, Docker. PostgreSQL 16 primary и реплика ограничены **1 CPU каждый** (`cpus: ${PG_CPUS:-1.0}` в compose), `shared_buffers = 512MB`. Генератор нагрузки работает на той же VM. Абсолютные числа на MacBook будут другими, важно соотношение до / после.
- Генератор `cmd/dbbench` ходит в базу напрямую через `internal/store`, без gRPC и Redis: SIS #3 про базу, а протокол уже померили в SIS #2. Эмулируются 3 инстанса сервиса по 32 соединения, как в SIS #1.
- Open loop с постоянным RPS, latency считается от запланированного момента отправки (без coordinated omission, как в SIS #2). Каждый прогон: 5 с прогрева + 20 с замера, 3 повтора, в таблицах медианы. Между прогонами ждём, пока в базах не останется активных запросов.
- Таймауты боевые: `statement_timeout = 300ms`, context запроса 300 мс (в коде SIS #3 на 50 мс длиннее, см. раздел про PgBouncer). Запрос, который не уложился, считается ошибкой, а не медленным ответом.
- Нагрузка **x1** = целевая нагрузка на БД из SIS #1: 200 GetImage + 100 галерей + 50 лент тега + 50 загрузок (+ 50 complete/ready) в секунду, плюс flush 5 000 счётчиков каждые 5 с. **x2** — то же самое, умноженное на 2.
- Стадии добавляют изменения по одному, чтобы был виден вклад каждого:

| Стадия | Схема и код | Реплика | PgBouncer |
|---|---|---|---|
| S0 (до) | SIS #2: `001_init.sql`, код `cmd/dbbench/sis2` | нет | нет |
| S1 | SIS #3: `image_tags`, fillfactor, партиции, настройки планировщика, CTE, таймаут без разрыва соединения | нет | нет |
| S2 | как S1 | да | нет |
| S3 (после) | как S1 | да | да |

### Изолированные операции (каждая отдельно, таймаут 2 с)

Сначала каждая операция гоняется отдельно, чтобы увидеть её собственную latency без влияния соседей ([`isolated.json`](../results/sis3/isolated.json)). Лента тега здесь всего 10 RPS, иначе «до» не успевает ответить вообще.

| Операция | RPS | До p50 / p95 / p99, мс | После p50 / p95 / p99, мс | Ошибки до → после |
|---|---|---|---|---|
| GetImage | 200 | 1.3 / 2.2 / 5.5 | 1.5 / 3.8 / 6.4 | 0 → 0 |
| Галерея | 100 | 2.1 / 4.9 / 7.5 | 2.3 / 5.5 / 9.0 | 0 → 0 |
| Лента тега | 10 | 838.4 / 1840.5 / 1990.7 | 2.3 / 7.8 / 16.1 | 62 из 200 (31 %) → 0 |
| CreateImage | 50 | 3.9 / 6.9 / 11.5 | 3.5 / 5.5 / 9.0 | 0 → 0 |
| Complete + MarkReady | 50 | 3.4 / 6.0 / 9.9 | 3.5 / 6.3 / 9.8 | 0 → 0 |

### Смешанная нагрузка, стадии S0 → S3 ([`mixed.json`](../results/sis3/mixed.json))


**x1, целевая нагрузка** — p50 / p95 / p99 в мс (медиана 3 повторов); в скобках доля ошибок за все 3 повтора

| Стадия | GetImage | Галерея | Лента тега | CreateImage | Complete | Flush 5k, p50 мс | backends primary |
|---|---|---|---|---|---|---|---|
| S0 до (SIS #2) | 284.2 / 300.3 / 301.5 (94.1 %) | 281.3 / 299.7 / 301.8 (95.8 %) | ✗ (100 %) | 215.6 / 294.7 / 296.9 (97.3 %) | ✗ (80 %) | ✗ (100 %) | 96 |
| S1 + схема/индексы/партиции | 1.2 / 3.2 / 7.0 | 2.1 / 4.8 / 8.7 | 2.7 / 6.1 / 10.8 | 4.2 / 8.5 / 59.0 | 3.3 / 6.9 / 40.0 | 83 (1 из 12 упали) | 99 |
| S2 + реплика | 1.3 / 3.4 / 10.9 | 2.3 / 5.0 / 9.9 (0.1 %) | 2.8 / 5.6 / 10.0 (0.3 %) | 4.2 / 28.6 / 457.1 (1.9 %) | 3.2 / 22.1 / 87.3 (0.4 %) | 79 | 106 |
| S3 + PgBouncer (после) | 1.3 / 3.0 / 5.9 (0.3 %) | 2.2 / 4.7 / 8.1 (0.1 %) | 2.8 / 5.3 / 9.1 | 4.4 / 8.6 / 27.7 (0.3 %) | 3.5 / 7.9 / 16.2 | 93 (1 из 12 упали) | 16 |

**x2, двойная нагрузка** — p50 / p95 / p99 в мс (медиана 3 повторов); в скобках доля ошибок за все 3 повтора

| Стадия | GetImage | Галерея | Лента тега | CreateImage | Complete | Flush 5k, p50 мс | backends primary |
|---|---|---|---|---|---|---|---|
| S0 до (SIS #2) | 297.1 / 301.2 / 302.0 (99.4 %) | 295.2 / 301.7 / 301.7 (100 %) | ✗ (100 %) | 297.9 / 298.6 / 298.6 (100 %) | ✗ (100 %) | ✗ (100 %) | 93 |
| S1 + схема/индексы/партиции | 1.2 / 4.8 / 17.9 | 2.3 / 8.6 / 23.1 | 2.9 / 10.9 / 24.7 | 4.3 / 23.4 / 134.3 | 4.0 / 20.1 / 88.9 | 191 (1 из 12 упали) | 97 |
| S2 + реплика | 1.2 / 4.2 / 18.0 | 2.4 / 10.7 / 67.8 (0.3 %) | 2.9 / 12.5 / 47.8 (0.4 %) | 4.2 / 19.3 / 61.6 | 3.9 / 19.6 / 47.4 | 164 | 86 |
| S3 + PgBouncer (после) | 1.3 / 6.2 / 17.0 (3.4 %) | 2.4 / 8.8 / 25.3 (2.6 %) | 2.8 / 9.8 / 30.8 (2.2 %) | 4.7 / 20.8 / 47.6 (5.5 %) | 4.4 / 19.8 / 46.5 (0.6 %) | 129 | 40 |

Ошибки в S1–S3 не размазаны по всем повторам, а приходятся на отдельные просадки стенда. S2 x1: 3 и 82 ошибки в двух повторах из трёх. S2 x2: 58 в одном. S3 x1: 51 в одном. S3 x2: 1 621 в одном, два других чистые. Разбивка по каждому повтору лежит в [`dbbench_log_part3_mixed_pool.txt`](../results/sis3/dbbench_log_part3_mixed_pool.txt).

## Откуда взялся каждый выигрыш

Каждый пункт: что поменяли, во сколько раз это помогло по замерам и почему это работает. Отдельно указана цена изменения.

**1. Лента тега: `image_tags` вместо GIN.** Главный выигрыш SIS #3.
- EXPLAIN 04: **1 392 мс → 0.19 мс**, буферы 94 896 → 164. Изолированно при 10 RPS: p50 **838 мс → 2.3 мс**, p99 1 991 → 16 мс, ошибки 31 % → 0.
- Почему: GIN находит *все* картинки с тегом, но не умеет отдавать их в порядке `created_at`. Postgres читает все совпадения из heap, фильтрует и сортирует, и работа растёт с популярностью тега (75 мс у хвостового, 1.4 с у `nature`). B-tree `(tag, created_at, image_id)` уже лежит в нужном порядке, поэтому `LIMIT 20` читает ровно 20 записей. Index Only Scan даже не ходит в heap `image_tags`. Keyset-курсор `(created_at, image_id) < (...)` превращается в `Index Cond`, и глубокая страница стоит столько же, сколько первая (05: 0.3 мс).
- Почему S0 развалился целиком, включая GetImage: ~10 % лент приходятся на `nature`, это ~5 запросов в секунду по ~1.3 с каждый, и каждый занимает ещё 2 parallel worker'а. Одно ядро primary такого не вытягивает. Очередь растёт, все запросы, даже PK-lookup'ы, упираются в таймаут 300 мс, и в S0 при x1 ошибок 94–100 %. Убрали этот запрос, и та же база держит x1 и x2 с p99 чтений < 25 мс.
- Цена: +1.8M строк / 182 MB на 1M картинок и 1–4 `INSERT` при переходе в READY (делает триггер). Взамен ушла поддержка GIN на каждой вставке.

**2. Настройки планировщика (`003_db_settings.sql`).**
- `jit = off`: в плане 04 «до» JIT потратил на компиляцию **72 мс** из 1 392. На OLTP-запросах по 1–20 строк JIT не окупается никогда, а включается сам, как только оценка стоимости превышает `jit_above_cost` (на больших данных это случается неожиданно).
- `work_mem = 16MB`: «до» сортировка уходила на диск (`external merge Disk: 41488kB`), а bitmap становился lossy (`lossy=9469`) и Postgres перепроверял целые страницы. В новых планах сортировок нет, но 16 MB на операцию оставляют запас (пул 16 × 16 MB без проблем помещается в память).
- `random_page_cost = 1.1`: данные на SSD, случайное чтение почти не дороже последовательного. Планировщик охотнее выбирает индексы.

**3. `image_stats`: `fillfactor = 70` + flush пачками по 500.**
- HOT-апдейтов **0 % → 99.9 %**. Индекс `image_stats_pkey` за 15 flush'ей вырос ×2.0 «до» и не вырос «после», таблица +30 % «до» и 0 % «после». p50 одного flush на 20k id: 294 → 159 мс.
- Почему: при HOT-апдейте новая версия строки ложится на ту же страницу и индекс не трогается. Это меньше записи, меньше WAL, не раздувается индекс, меньше работы autovacuum. Без свободного места на странице HOT невозможен.
- Пачки по 500: каждая пачка укладывается в `statement_timeout`. В смешанной нагрузке S0 **все** flush'и падали по таймауту, в S1–S3 они проходят: из 12 flush'ей за три повтора падал максимум один, в моменты просадки стенда.
- Цена: таблица на 30 % больше сразу после `VACUUM FULL` (63.5 MB против 44.5 MB). Для существующей таблицы новый fillfactor применяется только к новым страницам, в проде её надо один раз переписать (`pg_repack`).

**4. Партиционирование `idempotency_keys`.**
- Очистка 1M ключей: **8.7 с → 0.16 с**. WAL **109 MB → 0.1 MB**. Таблица после очистки 199 MB (место не вернулось, 1M мёртвых строк ждут autovacuum) против 18 MB. CreateImage во время очистки: p95/p99 99/223 мс и 2 таймаута против максимума 58 мс.
- Почему: `DELETE` удаляет строки по одной. Каждая строка — это запись в heap, в индексы и в WAL, и весь этот WAL ещё и реплицируется. `DROP` партиции — это удаление файлов и одна запись в каталоге. `DETACH ... CONCURRENTLY` не берёт `ACCESS EXCLUSIVE` на родительскую таблицу, поэтому вставки в неё не останавливаются.
- Цена: lookup ключа смотрит в 2 партиции (0.026 → 0.045 мс), плюс advisory lock на CreateImage, потому что уникальность между партициями больше не гарантируется PK.

**5. CreateImage за 4 round trip'а вместо 6.**
- Было: `BEGIN`, `INSERT key ... ON CONFLICT`, `INSERT images`, `INSERT image_stats`, `UPDATE key SET resource_id`, `COMMIT`. Стало: `BEGIN`, batch (advisory lock + lookup), один CTE с тремя `INSERT`, `COMMIT`.
- Изолированно при 50 RPS: p50 3.9 → 3.5 мс, p95 6.9 → 5.5, p99 11.5 → 9.0. При этом запрос теперь делает больше (триггер ленты, advisory lock), а стоит меньше: каждый сэкономленный round trip — это ~0.3–0.5 мс сети и протокола.

**6. Read replica.**
- CPU primary при x2: **68 % → 43 %** ядра (S1 → S2, [`cpu_by_stage.txt`](../results/sis3/cpu_by_stage.txt)). Реплика берёт 28 %, из них ~10–14 % — просто проигрывание WAL (видно в S1, где читателей на реплике нет).
- В latency на x2 это видно по записям, которые остались на primary: CreateImage p99 134 → 62 мс, Complete 89 → 47 мс. Чтения с реплики на этом стенде не стали быстрее (галерея p99 23 → 68 мс): реплика делит 2 vCPU с primary, PgBouncer и генератором, а лаг в одном прогоне подскакивал до 1.2 с. На отдельной машине реплика добавляет целое ядро, здесь оно у неё общее.
- Почему это правильно и при SIS #1-нагрузке: списки — самые тяжёлые и самые частые некешируемые чтения, и их перенос освобождает primary под записи, которым реплика помочь не может. GetImage и своя галерея остались на primary ради консистентности (см. таблицу маршрутизации).

**7. PgBouncer.**
- Backends на primary: **96–106 → 16** при той же нагрузке. CPU primary при x2: 43 % → 36 %, при x1 31 % → 23 %. При x1 у S3 лучшие хвосты из всех стадий: CreateImage p99 27.7 мс против 59 (S1) и 457 (S2).
- Отдельный эксперимент `pool` (closed loop, каждый инстанс держит все 32 соединения занятыми):
  - 5 инстансов: **2 910 → 3 903 ops/s (+34 %)**, p99 GetImage 144 → 115 мс, ошибок 0.5 % → 0.
  - 10 инстансов (горизонтальное масштабирование из SIS #4): напрямую **открылось только 183 соединения из 320** (`FATAL: sorry, too many clients already`), пропускная способность 2 499 ops/s при 18 % ошибок. Через PgBouncer 3 832 ops/s, 0 ошибок, 16 backends.
- Почему: 176 активных backend'ов на одном ядре большую часть времени ждут CPU и мешают друг другу (переключения контекста, конкуренция за `ProcArrayLock` при снятии снапшотов, у каждого свой кеш каталога). 16 backend'ов загружают ядро полностью без этих накладных расходов, а лишние запросы ждут в очереди PgBouncer, где ожидание ничего не стоит.
- Цена: лишний сетевой хоп (+0.1–0.2 мс на p50) и очередь. В одном из трёх прогонов x2 стенд просел (два других прошли без ошибок), 16 серверных соединений не хватило, чтобы переждать просадку, и за три прогона 3.4 % GetImage не уложились в 300 мс. У S2 с её 96 соединениями на primary было 0–0.4 %. Регулируется `default_pool_size`. Мы оставили 16, потому что ядро у primary одно, а пробный прогон с 32 дал ту же картину.

**8. Отмена запроса без закрытия соединения.** Без этой правки PgBouncer под нагрузкой не работал совсем (см. раздел про PgBouncer): ~80 тыс. логинов и 11.6 тыс. разорванных серверных соединений. С ней за прогон S3 312 логинов, из них 192 — прогрев пулов, и 59 разрывов.

**Что не дало выигрыша (и это ожидаемо).** GetImage и галерея (EXPLAIN 01–03, изолированные прогоны) уже в SIS #2 шли по правильным индексам: `Index Scan` с `LIMIT 20`, ~0.1 мс внутри базы. Планы и число буферов совпадают, разница p95 в 1–2 мс в изолированных прогонах лежит в пределах шума стенда (порядок прогонов чередовался).

## Ограничения и что дальше

- Числа сняты на 2 vCPU, где primary, реплика, PgBouncer и генератор делят одну машину. Реплика тут не получает «бесплатного» железа, как в продакшене, поэтому её эффект скорее занижен.
- 1M картинок вместо 20M из SIS #1. Выводы от этого только сильнее: время ленты тега «до» растёт линейно с числом картинок под тегом, «после» не зависит от него.
- Failover primary → sync standby (SIS #1, failure mode 3) здесь не поднимался: реплика асинхронная и обслуживает чтения. Для RPO 0 нужен второй standby с `synchronous_standby_names` и оркестратор (Patroni). Это ближе к SIS #4.
- SIS #4: кеш списков в Redis (тогда большая часть list-запросов вообще не дойдёт до базы), Kafka вместо in-process очереди, горизонтальное масштабирование сервиса. Последнее теперь упирается не в `max_connections`, а в `default_pool_size` PgBouncer.

## Запуск (нужен только Docker Desktop)

| Команда | Что делает |
|---|---|
| `docker compose up -d --build` | primary + реплика + PgBouncer + Redis + сервис (gRPC :9090, REST :8080) |
| `docker compose run --rm test` | `go test ./...`, включая интеграционные тесты на PostgreSQL |
| `make dbbench` | весь SIS #3: сид 1M, EXPLAIN, flush, purge, isolated, mixed, pool → `results/sis3/` |
| `DBBENCH_ARGS="seed explain" make dbbench` | только EXPLAIN ANALYZE до/после |
| `DBBENCH_ARGS="-rows 200000 all" make dbbench` | то же на 200k картинок, быстрее |
| `PG_CPUS=2 make dbbench` | дать primary и реплике по 2 CPU |
| `docker compose --profile tools --profile faults down -v` | остановить всё и стереть обе базы |

Полный `make dbbench` идёт ~40 минут: сид ~2.5 мин, explain/flush/purge ~3 мин, isolated ~11 мин, mixed ~15 мин, pool ~6 мин. Docker Desktop'у нужно не меньше 6 GB памяти.

Проверить руками:

| Команда | Что увидите |
|---|---|
| `psql postgres://imagehost:imagehost@localhost:6432/pgbouncer -c "SHOW POOLS"` | пулы PgBouncer по базам |
| `psql postgres://imagehost:imagehost@localhost:55433/imagehost -c "select pg_is_in_recovery()"` | `t`: это реплика |
| `psql postgres://imagehost:imagehost@localhost:5432/imagehost -c "select * from pg_stat_replication"` | реплика подключена, `replay_lag` |
| `psql postgres://imagehost:imagehost@localhost:5432/imagehost -c "select * from idem_maintain()"` | создание партиций (пусто, если всё уже создано) |
| `psql postgres://imagehost:imagehost@localhost:5432/imagehost -c "\d+ idempotency_keys"` | список дневных партиций |

## Структура (новое в SIS #3)

```
migrations/002_sis3_tuning.sql   image_tags + триггер, fillfactor, партиции idempotency_keys, idem_maintain()
migrations/003_db_settings.sql   jit/random_page_cost/work_mem на уровне БД, autovacuum для горячих таблиц
internal/store/postgres.go       версии миграций, CreateImage через CTE, advisory lock, маршрутизация чтений,
                                 MaintainPartitions (DETACH CONCURRENTLY), flush пачками, cancel вместо close
internal/store/postgres_test.go  интеграционные тесты (нужен TEST_DATABASE_URL, в compose задан)
docker/postgres/                 pg_hba.conf primary и entrypoint реплики (роль replicator, слот, pg_basebackup)
docker/pgbouncer/                pgbouncer.ini, userlist.txt
cmd/dbbench/                     генератор: seed.sql, explain, isolated, mixed, flush, purge, pool
cmd/dbbench/sis2/store.go        код хранилища из SIS #2 (SQL без изменений), это «до» в бенчмарке
results/sis3/                    explain/*.txt, *.json, логи прогонов
docs/SIS2.md                     описание SIS #2
```
