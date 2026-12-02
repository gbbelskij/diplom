# Шаг 1. Проектирование и каркас (этапы 1 и 2 плана)

- **Коммит:** `06187e4` — «Проектирование и каркас Config Platform (этапы 1 и 2)»
- **План:** [раздел 16 архитектурного документа](../architecture.md#16-план-реализации)

**Итог.** Готовы контракты API, схема событий, модель данных и 15 архитектурных решений (этап 1). Собран работающий каркас (этап 2): монорепозиторий, генерация кода, четыре сервиса, тесты, локальное окружение в Docker Compose и CI. Бизнес-логики пока нет: RPC отвечают `UNIMPLEMENTED`, её реализуют этапы 3 и 4.

---

## Этап 1. Проектирование

### 1.1 Контракты API и схема событий

Контракты лежат в пакете `configplatform.v1` — [api/proto/configplatform/v1](../../api/proto/configplatform/v1).

| Файл | Содержимое |
|---|---|
| [events.proto](../../api/proto/configplatform/v1/events.proto) | `ConfigEvent` — событие об изменении конфигурации. Его публикует Outbox Relay в Kafka, а узел доставки рассылает подписчикам. Событие несёт полное содержимое (ADR-6). Здесь же перечисления `ConfigKind` (`JSON`, `FEATURE_FLAG`) и `ChangeType` (`CREATED`, `UPDATED`, `ROLLED_BACK`, `DELETED`) |
| [watch.proto](../../api/proto/configplatform/v1/watch.proto) | `WatchService.Watch` — двунаправленный стрим подписки. Клиент отправляет `Subscribe` (namespace, ключи, известные ему версии), `Unsubscribe` и `Ack`. Сервер отвечает `snapshot`, `update`, `Heartbeat`, `SyncComplete` (начальная синхронизация завершена) и `Resync` (переподключиться, с причиной) |
| [config.proto](../../api/proto/configplatform/v1/config.proto) | `ConfigService` — 15 RPC управления: namespace, конфигурации, история версий, diff, откат, удаление, проверка, схемы, аудит. Для каждого RPC задан REST-маршрут для grpc-gateway; полная таблица маршрутов — в [разделе 6.2](../architecture.md#62-rest-через-grpc-gateway-используется-web-ui) |

Правила проверки запросов записаны прямо в proto-файлах аннотациями protovalidate и выполняются на сервере до вызова обработчика:

- namespace имеет вид `сервис.окружение`: `^[a-z][a-z0-9-]{0,62}\.[a-z][a-z0-9-]{0,62}$`;
- ключ — `^[a-z0-9][a-z0-9._-]{0,127}$`: в нём нет `:` и `/`, которые сломали бы REST-маршруты вроде `…/{key}:rollback`;
- содержимое — от 1 байта до 1 МБ;
- `expected_version`, `to_version` и `version` в `Ack` — неотрицательные или положительные по смыслу;
- размер страницы — не больше 500;
- правила на несколько полей: в `DiffVersions` версии должны различаться, в `ListAudit` начало периода должно быть раньше конца.

Из proto генерируется код (настройки — в разделе 2.2):

| Каталог | Что генерируется |
|---|---|
| [api/gen/go/configplatform/v1](../../api/gen/go/configplatform/v1) | Go-типы сообщений, gRPC-клиенты и серверы, обработчики grpc-gateway |
| [api/gen/openapi/openapi.yaml](../../api/gen/openapi/openapi.yaml) | OpenAPI 3, источник TypeScript-типов для Web UI на этапе 6 |

### 1.2 Модель данных

Схема БД задана миграциями goose в [migrations](../../migrations):

| Миграция | Что создаёт |
|---|---|
| [00001_namespaces.sql](../../migrations/00001_namespaces.sql) | функцию `forbid_mutation()`, которая запрещает `UPDATE` и `DELETE` в журнальных таблицах; таблицу `namespaces` с проверкой формата имени |
| [00002_schemas.sql](../../migrations/00002_schemas.sql) | таблицу `schemas`: JSON Schema версионируются по имени внутри namespace, строки только добавляются |
| [00003_configs.sql](../../migrations/00003_configs.sql) | таблицы `configs` и `config_versions`: глобальная `revision`, проверки содержимого и откатов, отложенный внешний ключ «`current_version` указывает на существующую версию», запрет изменения версий |
| [00004_audit_log.sql](../../migrations/00004_audit_log.sql) | таблицу `audit_log` с индексами под фильтры UI (namespace, автор, период); строки только добавляются |
| [00005_outbox.sql](../../migrations/00005_outbox.sql) | таблицу `outbox` с частичным индексом неопубликованных событий и триггером, который вызывает `pg_notify('outbox')` после каждой вставки |
| [migrations.go](../../migrations/migrations.go) | встраивание SQL-файлов в бинарник через `embed` |

Гарантии раздела 8 плана закреплены в самой БД, а не только в коде (ADR-14):

- версии, схемы и аудит нельзя изменить или удалить;
- текущая версия конфигурации всегда ссылается на существующую строку `config_versions`;
- у удалённой версии нет содержимого, у остальных есть и содержимое, и его хеш;
- откат ссылается на существующую более раннюю версию того же ключа;
- схема конфигурации принадлежит тому же namespace;
- форматы namespace и ключей в БД совпадают с правилами protovalidate.

ER-диаграмма и правила версионирования — в [разделе 5](../architecture.md#5-модель-данных-и-версионирование).

SQL-запросы для sqlc лежат в [internal/storage/postgres/queries](../../internal/storage/postgres/queries):

| Файл | Запросы |
|---|---|
| [namespaces.sql](../../internal/storage/postgres/queries/namespaces.sql) | создание namespace, поиск по имени, список с числом конфигураций |
| [configs.sql](../../internal/storage/postgres/queries/configs.sql) | чтение по ключу, создание, увеличение версии с проверкой `expected_version` (оптимистичная блокировка), запись версии, история, список конфигураций, индекс версий для узлов доставки, снимки для подписки |
| [schemas.sql](../../internal/storage/postgres/queries/schemas.sql) | новая версия схемы, чтение по id, по версии и последней, список последних версий |
| [audit.sql](../../internal/storage/postgres/queries/audit.sql) | запись в аудит и выборка с фильтрами |
| [outbox.sql](../../internal/storage/postgres/queries/outbox.sql) | вставка события, выборка пакета с `FOR UPDATE SKIP LOCKED`, отметка о публикации, очистка, размер очереди |

Go-код запросов генерирует sqlc в [internal/storage/postgres/db](../../internal/storage/postgres/db).

### 1.3 Архитектурные решения (ADR)

Решения лежат в [docs/adr](../adr/README.md). ADR-1 — ADR-10 перенесены из плана с развёрнутым обоснованием, ADR-11 — ADR-15 приняты на этом шаге.

| № | Решение |
|---|---|
| [ADR-1](../adr/0001-kafka-event-bus.md) | Kafka как шина событий между контурами |
| [ADR-2](../adr/0002-transactional-outbox.md) | Transactional Outbox |
| [ADR-3](../adr/0003-broadcast-consumption.md) | Каждый узел доставки читает все партиции |
| [ADR-4](../adr/0004-grpc-bidirectional-streaming.md) | gRPC bidirectional streaming для доставки |
| [ADR-5](../adr/0005-at-least-once-idempotency.md) | At-least-once и идемпотентность по версии |
| [ADR-6](../adr/0006-event-carried-state.md) | Полное содержимое конфигурации в событии |
| [ADR-7](../adr/0007-postgresql-source-of-truth.md) | PostgreSQL как источник истины |
| [ADR-8](../adr/0008-rollback-as-new-version.md) | Откат как новая версия |
| [ADR-9](../adr/0009-fail-static-sdk.md) | Fail-static SDK с файловым кэшем |
| [ADR-10](../adr/0010-web-ui-single-entry-point.md) | Web UI — единственный интерфейс изменений |
| [ADR-11](../adr/0011-feature-flags-as-configs.md) | Feature flags — конфигурации вида `feature_flag` |
| [ADR-12](../adr/0012-api-module-and-generated-code.md) | Отдельный Go-модуль `api`, сгенерированный код хранится в репозитории |
| [ADR-13](../adr/0013-sql-first-goose-sqlc.md) | SQL-first: миграции goose, запросы sqlc |
| [ADR-14](../adr/0014-database-level-invariants.md) | Инварианты модели данных на уровне PostgreSQL |
| [ADR-15](../adr/0015-content-representation.md) | Содержимое: JSON-строка в API управления, байты в событиях |

### 1.4 Архитектурный документ

[docs/architecture.md](../architecture.md) приведён в соответствие с принятыми решениями:

- раздел 4.2 — транзакция записи с оптимистичной блокировкой и NOTIFY через триггер;
- раздел 5 — ER-диаграмма по реальной схеме и уточнённые правила версионирования;
- раздел 6 — вместо эскиза proto ссылки на настоящие контракты, выдержка схемы событий и полная таблица REST-маршрутов;
- разделы 12, 13.3 и 14 — размер образов, состав CI, фактическая структура репозитория;
- раздел 18 — ADR-11 — ADR-15.

Схемы архитектуры лежат в [docs/diagrams](../diagrams).

---

## Этап 2. Каркас

### 2.1 Модули Go

| Модуль | Назначение |
|---|---|
| [go.mod](../../go.mod) — `github.com/gbbelskij/diplom` | сервисы и внутренние пакеты |
| [api/go.mod](../../api/go.mod) — `github.com/gbbelskij/diplom/api` | сгенерированный код; от него зависят сервер и будущий Go SDK, при этом SDK не тянет зависимости сервера |
| [tools/go.mod](../../tools/go.mod) — `github.com/gbbelskij/diplom/tools` | закреплённые версии protoc-gen-go, protoc-gen-go-grpc, protoc-gen-grpc-gateway, protoc-gen-openapi, sqlc и goose; запуск — `go -C tools tool <имя>` |

Модули связаны директивами `replace`, а не `go.work`: `go mod tidy` не поддерживает workspace (ADR-12).

### 2.2 Генерация кода

| Файл | Назначение |
|---|---|
| [buf.yaml](../../buf.yaml) | модуль `api/proto`, зависимости (protovalidate, googleapis), правила `buf lint` (STANDARD) и `buf breaking` (FILE) |
| [buf.lock](../../buf.lock) | закреплённые версии зависимостей buf |
| [buf.gen.yaml](../../buf.gen.yaml) | четыре плагина: Go-сообщения, gRPC, grpc-gateway, OpenAPI |
| [sqlc.yaml](../../sqlc.yaml) | генерация Go-кода запросов по схеме из `migrations` (pgx/v5) |

`make generate` перегенерирует всё. Сгенерированный код хранится в репозитории, CI проверяет, что он не устарел.

### 2.3 Сервисы

| Точка входа | Что делает сейчас |
|---|---|
| [cmd/config-api/main.go](../../cmd/config-api/main.go) | gRPC `:9090` с `ConfigService`, REST `:8080`, admin `:8081`. REST-шлюз ходит в gRPC через loopback, поэтому REST-запросы проходят те же интерсепторы, что и gRPC. Готовность проверяет PostgreSQL и Redis |
| [cmd/delivery-node/main.go](../../cmd/delivery-node/main.go) | gRPC `:9090` с `WatchService`, admin `:8081`. Готовность проверяет PostgreSQL, Redis и Kafka |
| [cmd/outbox-relay/main.go](../../cmd/outbox-relay/main.go) | admin `:8081`. Готовность проверяет PostgreSQL, Redis и Kafka |
| [cmd/migrate/main.go](../../cmd/migrate/main.go) | команды `up`, `down`, `status`. Держит блокировку на время миграции, поэтому безопасен при параллельном запуске |

Обработчики RPC пока заглушки: [internal/configapi/server.go](../../internal/configapi/server.go) и [internal/delivery/server.go](../../internal/delivery/server.go).

Общие внутренние пакеты:

| Файл | Назначение |
|---|---|
| [internal/config/config.go](../../internal/config/config.go) | конфигурация из переменных окружения: общие настройки, PostgreSQL, Redis, Kafka |
| [internal/observability/logger.go](../../internal/observability/logger.go) | JSON-логи на `log/slog` |
| [internal/observability/admin.go](../../internal/observability/admin.go) | `/healthz`, `/readyz` (проверки параллельно, таймаут 2 с, отчёт в JSON) и `/metrics` |
| [internal/lifecycle/lifecycle.go](../../internal/lifecycle/lifecycle.go) | запуск HTTP- и gRPC-серверов и остановка в обратном порядке по SIGTERM |
| [internal/rpc/server.go](../../internal/rpc/server.go) | gRPC-сервер с перехватом паник и protovalidate, health-сервис, reflection |
| [internal/storage/postgres/postgres.go](../../internal/storage/postgres/postgres.go) | пул соединений pgx и мигратор goose |
| [internal/cache/redis/redis.go](../../internal/cache/redis/redis.go) | клиент Redis |
| [internal/broker/kafka/kafka.go](../../internal/broker/kafka/kafka.go) | клиент Kafka (franz-go) |
| [internal/testutil/pgtest/pgtest.go](../../internal/testutil/pgtest/pgtest.go) | PostgreSQL в testcontainers: один контейнер на пакет, мигрированная шаблонная БД и отдельная копия для каждого теста |

### 2.4 Тесты

| Файл | Что проверяет |
|---|---|
| [internal/storage/postgres/schema_test.go](../../internal/storage/postgres/schema_test.go) | интеграционные тесты на PostgreSQL 17: полный жизненный цикл версии (создание → изменение → конфликт `expected_version` → откат → удаление); неизменяемость истории; отложенный внешний ключ; ограничения строк версий; схемы; outbox (`NOTIFY`, `SKIP LOCKED`, очистка); совпадение форматов идентификаторов в API и БД; откат миграций до нуля и повторное применение |
| [internal/contract/contract_test.go](../../internal/contract/contract_test.go) | правила protovalidate на корректных и некорректных запросах; соответствие REST-маршрутов RPC, включая `:rollback`, `:validate` и параметры строки запроса; сериализация `ConfigEvent` |
| [internal/rpc/server_test.go](../../internal/rpc/server_test.go) | цепочка интерсепторов: невалидный запрос → `InvalidArgument`, валидный доходит до обработчика, паника → `Internal`; health-сервис |
| [internal/lifecycle/lifecycle_test.go](../../internal/lifecycle/lifecycle_test.go) | остановка всех серверов по отмене контекста; отказ одного компонента останавливает остальные |
| [internal/observability/admin_test.go](../../internal/observability/admin_test.go) | liveness, readiness (успех, отказ, таймаут), метрики |
| [internal/config/config_test.go](../../internal/config/config_test.go) | значения по умолчанию, переопределение, обязательные переменные |

`make test-unit` — быстрые тесты без Docker, `make test` — все тесты, включая интеграционные.

### 2.5 Docker и локальное окружение

| Файл | Назначение |
|---|---|
| [Dockerfile](../../Dockerfile) | multi-stage сборка, один файл на все сервисы (аргумент `SERVICE`); итоговый образ — `distroless/static` от непривилегированного пользователя |
| [.dockerignore](../../.dockerignore) | исключает из контекста сборки документацию, тесты и служебные каталоги |
| [deploy/docker-compose.yml](../../deploy/docker-compose.yml) | PostgreSQL 17, Redis 7.4, Kafka 4.3 в режиме KRaft (один брокер); создание топика `config.events` (6 партиций, хранение 7 дней); миграции; три сервиса. Порты на хосте переопределяются переменными окружения |
| [scripts/smoke.sh](../../scripts/smoke.sh) | ждёт готовности всех сервисов и проверяет цепочку REST → gRPC → валидация: невалидный namespace → 400, валидный запрос → 501 (обработчик ещё не реализован); метрики отдаются |

Запуск: `make up`, проверка: `make smoke`, остановка: `make down`.

### 2.6 CI

[.github/workflows/ci.yml](../../.github/workflows/ci.yml):

| Задача | Что делает |
|---|---|
| `proto` | `buf lint`, проверка форматирования, `buf breaking` для pull request |
| `generated` | `make check-generated`: сгенерированный код совпадает с закоммиченным |
| `lint` | golangci-lint |
| `test` | все тесты с `-race`, включая интеграционные; покрытие |
| `smoke` | поднимает Docker Compose и запускает `scripts/smoke.sh` |
| `images` | собирает образы четырёх сервисов; при push в `main` публикует их в GHCR |

### 2.7 Инструменты разработчика

| Файл | Назначение |
|---|---|
| [Makefile](../../Makefile) | `generate`, `lint`, `test`, `test-unit`, `build`, `images`, `up`, `down`, `smoke`, `check-generated`, `migrate-*` |
| [.golangci.yml](../../.golangci.yml) | набор линтеров и форматтеров (gofmt, goimports) |
| [.editorconfig](../../.editorconfig) | единое форматирование файлов |
| [.gitignore](../../.gitignore) | бинарники, отчёты покрытия, локальные файлы |
| [README.md](../../README.md) | обзор, структура, команды, переменные окружения |

---

## Как проверялся результат

- `buf lint`, `buf format` и golangci-lint — без замечаний.
- Все тесты проходят, включая интеграционные на PostgreSQL 17 в testcontainers.
- Повторная генерация кода не меняет ни одного файла.
- В Docker Compose применились все пять миграций, создан топик на 6 партиций, все три сервиса готовы. Smoke-тест проходит.
- По SIGTERM сервисы завершаются с кодом 0 меньше чем за секунду.
- Workflow GitHub Actions локально не запускался: первая проверка — при push в GitHub.

## Отличия от исходного плана

- Feature flags стали отдельным видом конфигурации со встроенной схемой (ADR-11).
- В API управления содержимое передаётся как JSON-строка, в событиях — как байты (ADR-15).
- JSON Schema получили имена и версии внутри namespace.
- В протокол подписки добавлены `SyncComplete` и перечисление причин `Resync`, в типы изменений — `CREATED`.
- Каждый RPC получил собственные типы запроса и ответа: этого требует `buf lint`, и так ответы можно расширять без нарушения совместимости.
- Появилась команда [cmd/migrate](../../cmd/migrate/main.go): миграции применяются отдельным шагом, а не при старте сервисов.
- `pg_notify` вызывает триггер БД, а не код приложения.
- Модули связаны через `replace` вместо `go.work`.
- Архитектурный документ и схемы перенесены в репозиторий: [docs/architecture.md](../architecture.md) и [docs/diagrams](../diagrams).

## Что осталось на следующие шаги

- Этап 3: реализовать `ConfigService` в [internal/configapi](../../internal/configapi) — транзакция записи, проверка по JSON Schema, diff, откат, аудит, аутентификация.
- Этап 4: цикл Outbox Relay и протокол `Watch` в [internal/delivery](../../internal/delivery).
- Go SDK (`sdk/go/configclient`), Web UI (`web/`), генератор нагрузки (`cmd/loadgen`) и Helm-чарт ещё не созданы — они появятся на этапах 5–8.
- Текст главы 2 пояснительной записки не написан.
