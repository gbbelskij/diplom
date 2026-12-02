# Config Platform

Система распределённого управления конфигурациями с подпиской на изменения на базе Go и Apache Kafka. Архитектура описана в [docs/architecture.md](docs/architecture.md), решения — в [docs/adr](docs/adr/README.md).

## Состояние

| Этап | Статус |
|---|---|
| 1. Проектирование: proto-контракты, модель данных, схема событий, ADR | готово |
| 2. Каркас: монорепозиторий, buf, sqlc, Docker Compose, CI | готово |
| 3. Config API | сервис зарегистрирован, RPC возвращают `UNIMPLEMENTED` |
| 4. Доставка | узел доставки и Outbox Relay запускаются, проверяют зависимости, логики нет |

## Структура

```text
api/
  proto/configplatform/v1/   контракты: config.proto, watch.proto, events.proto
  gen/go/                    сгенерированный Go-код (отдельный модуль .../api)
  gen/openapi/openapi.yaml   OpenAPI 3 для Web UI
cmd/
  config-api/                gRPC :9090, REST (grpc-gateway) :8080, admin :8081
  outbox-relay/              admin :8081
  delivery-node/             gRPC WatchService :9090, admin :8081
  migrate/                   применение миграций: up | down | status
internal/
  config/                    конфигурация процессов из переменных окружения
  lifecycle/                 запуск компонентов и graceful shutdown
  observability/             JSON-логи, /healthz, /readyz, /metrics
  rpc/                       gRPC-сервер: protovalidate, recovery, health, reflection
  configapi/, delivery/      реализации сервисов (этапы 3 и 4)
  storage/postgres/          пул, мигратор, SQL-запросы и код sqlc (db/)
  cache/redis/, broker/kafka/ клиенты Redis и Kafka
  contract/                  контрактные тесты proto и REST-маршрутов
  testutil/pgtest/           PostgreSQL в testcontainers для интеграционных тестов
migrations/                  SQL-миграции goose, встроены в бинарник
deploy/docker-compose.yml    локальное окружение
docs/architecture.md         архитектура системы, diagrams/ — схемы
docs/adr/                    архитектурные решения
docs/steps/                  журнал выполненных шагов: что сделано и где лежит
tools/                       закреплённые версии buf-плагинов, sqlc, goose
```

## Требования

- Go 1.26+
- [buf](https://buf.build/docs/installation) 1.72+
- Docker с Compose v2 — для интеграционных тестов и локального окружения
- golangci-lint v2 — для `make lint`

sqlc, goose и protoc-плагины ставить не нужно: их версии закреплены в `tools/go.mod`, они запускаются через `go -C tools tool <name>`.

## Команды

| Команда | Что делает |
|---|---|
| `make generate` | `buf generate` и `sqlc generate` |
| `make lint` | `buf lint`, `buf format`, golangci-lint |
| `make test-unit` | быстрые тесты без Docker (`-short`) |
| `make test` | все тесты, включая интеграционные с PostgreSQL в testcontainers |
| `make build` | бинарники в `bin/` |
| `make up` / `make down` | поднять / остановить окружение в Docker Compose |
| `make smoke` | проверка поднятого окружения: готовность сервисов, REST → gRPC → валидация |
| `make check-generated` | перегенерировать код и убедиться, что он совпадает с закоммиченным |

## Локальный запуск

```bash
make up
make smoke
curl -s localhost:8081/readyz
curl -s -X PUT localhost:8080/v1/namespaces/payments/configs/rate-limits -d '{"content":"{}"}'
make down
```

Порты на хосте: REST 8080, gRPC Config API 9090, gRPC узла доставки 9091, admin-порты 8081–8083, PostgreSQL 5432, Redis 6379, Kafka 29092. Любой порт можно переопределить переменной окружения, например `CONFIG_API_HTTP_PORT=18080 make up`.

## Переменные окружения сервисов

| Переменная | По умолчанию | Сервисы |
|---|---|---|
| `LOG_LEVEL` | `info` | все |
| `ADMIN_ADDR` | `:8081` | все, кроме migrate |
| `SHUTDOWN_TIMEOUT` | `15s` | все, кроме migrate |
| `POSTGRES_DSN` | обязательна | все |
| `POSTGRES_MAX_CONNS` | `10` | все |
| `REDIS_ADDR`, `REDIS_PASSWORD`, `REDIS_DB` | адрес обязателен | config-api, outbox-relay, delivery-node |
| `KAFKA_BROKERS`, `KAFKA_TOPIC` | брокеры обязательны, топик `config.events` | outbox-relay, delivery-node |
| `GRPC_ADDR` | `:9090` | config-api, delivery-node |
| `HTTP_ADDR` | `:8080` | config-api |

## CI

`.github/workflows/ci.yml`: buf lint, format и breaking (для pull request), проверка актуальности сгенерированного кода, golangci-lint, тесты с `-race` (включая интеграционные), smoke-тест Docker Compose, сборка образов и публикация в GHCR при push в `main`.
