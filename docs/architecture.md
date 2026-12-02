# Архитектурный план ВКР

**Тема:** Разработка высоконагруженной системы распределённого управления конфигурациями с подпиской на изменения на базе Go и Apache Kafka

**Рабочее название системы:** Config Platform

---

## Содержание

1. [Контекст и цель](#1-контекст-и-цель)
2. [Требования](#2-требования)
3. [Архитектура верхнего уровня](#3-архитектура-верхнего-уровня)
4. [Компоненты](#4-компоненты)
5. [Модель данных и версионирование](#5-модель-данных-и-версионирование)
6. [Контракты API и схема событий](#6-контракты-api-и-схема-событий)
7. [Ключевые сценарии](#7-ключевые-сценарии)
8. [Гарантии согласованности и надёжности](#8-гарантии-согласованности-и-надёжности)
9. [Производительность и масштабирование](#9-производительность-и-масштабирование)
10. [Безопасность](#10-безопасность)
11. [Наблюдаемость](#11-наблюдаемость)
12. [Развёртывание](#12-развёртывание)
13. [Стек технологий](#13-стек-технологий)
14. [Структура репозитория](#14-структура-репозитория)
15. [План нагрузочного тестирования](#15-план-нагрузочного-тестирования)
16. [План реализации](#16-план-реализации)
17. [Риски и меры](#17-риски-и-меры)
18. [Архитектурные решения (ADR)](#18-архитектурные-решения-adr)
19. [Соответствие задачам ВКР](#19-соответствие-задачам-вкр)

---

## 1. Контекст и цель

### Проблемы традиционного подхода

| Проблема | Последствие |
|---|---|
| Настройки в файлах и переменных окружения | Любое изменение требует передеплоя сотен экземпляров |
| Нет единой точки доставки | Экземпляры одного сервиса работают с разными версиями конфигурации |
| Нет истории изменений | Неясно, кто и когда изменил параметр; откат медленный и ручной |

### Цель

Система, которая хранит конфигурации с версионированием и аудитом и доставляет изменения подписанным сервисам **в реальном времени, без перезапусков**.

### Целевые показатели

| Метрика | Цель |
|---|---|
| Задержка доставки изменения всем подписчикам (p99) | **< 1 с** |
| Одновременные подписки | **10 000+** |
| Масштабирование узлов доставки | горизонтальное, ×N |
| Откат на предыдущую версию | секунды, одной командой |

### Аналоги и что из них взято

| Решение | Механизм доставки | Что заимствуем | Чем отличается Config Platform |
|---|---|---|---|
| etcd | watch через gRPC-стримы, глобальная ревизия | ревизия и возобновление подписки с известной версии | схемы, аудит, namespace, UI — ориентирован на прикладные конфигурации, а не на служебные данные кластера |
| Consul KV | blocking queries (long polling) | — | push по стримам вместо long polling, хранение истории версий |
| Spring Cloud Config | Git-хранилище, pull клиентов, push через Spring Cloud Bus | история изменений как у Git | не привязан к JVM/Spring, push без refresh-эндпоинтов |
| Apollo | HTTP long polling, MySQL | модель namespace, публикация и откат, аудит | Go-стек, gRPC-стримы, событийная шина Kafka |

---

## 2. Требования

### 2.1 Функциональные

| ID | Требование |
|---|---|
| FR-1 | Создание, чтение, изменение и удаление конфигураций, сгруппированных по namespace (`<сервис>.<окружение>`, например `payments.prod`) |
| FR-2 | Каждое изменение создаёт новую неизменяемую версию; история версий доступна для просмотра и сравнения (diff) |
| FR-3 | Откат на любую предыдущую версию |
| FR-4 | Валидация содержимого по JSON Schema, привязанной к конфигурации |
| FR-5 | Защита от конкурентной перезаписи (оптимистичная блокировка по `expected_version`) |
| FR-6 | Журнал аудита: кто, что, когда, diff |
| FR-7 | Подписка сервиса на namespace или набор ключей; push изменений по мере появления |
| FR-8 | Клиентская библиотека Go SDK: локальный кэш, автопереподключение, типизированный доступ, колбэки на изменение |
| FR-9 | Feature flags как частный случай конфигурации (булевы и процентные флаги со схемой) |
| FR-10 | Web UI — единственный интерфейс изменения конфигураций; UI работает с Config API по REST |

### 2.2 Нефункциональные

| ID | Требование | Значение |
|---|---|---|
| NFR-1 | Задержка доставки end-to-end | p99 < 1 с, p50 < 200 мс |
| NFR-2 | Одновременные подписки | ≥ 10 000 на кластер, ≥ 5 000 на узел доставки |
| NFR-3 | Масштабируемость | линейный рост ёмкости при добавлении узлов доставки |
| NFR-4 | Доступность чтения | отказ любого одного пода не прерывает доставку; при полной недоступности платформы сервисы работают на последней известной конфигурации (fail-static) |
| NFR-5 | Надёжность | ни одно подтверждённое изменение не теряется (outbox + Kafka `acks=all`) |
| NFR-6 | Согласованность | монотонные версии; порядок изменений в пределах namespace сохраняется; конечная согласованность всех экземпляров с ограниченной задержкой |
| NFR-7 | Наблюдаемость | метрики задержки, лагов и числа стримов в Prometheus |
| NFR-8 | Переносимость | развёртывание в Kubernetes через Helm и локально через Docker Compose |

### 2.3 Допущения и ограничения

- Размер одной конфигурации — до 1 МБ (предел сообщения Kafka по умолчанию); типичный размер — единицы КБ.
- Частота изменений низкая (единицы–сотни в секунду), число читателей высокое — система оптимизирована под **fan-out**, а не под запись.
- Секреты (пароли, ключи) вне области работы; для них рекомендуется Vault. Поля, помеченные как чувствительные, маскируются в аудите.
- Один регион / один кластер Kubernetes; мультирегиональность — направление развития.

---

## 3. Архитектура верхнего уровня

![Архитектура системы](diagrams/architecture.svg)

Файлы схемы: [diagrams/architecture.svg](diagrams/architecture.svg) (вектор) и [diagrams/architecture.png](diagrams/architecture.png) (3544×2107 px, для вставки в пояснительную записку).

### Путь изменения

1. Администратор меняет конфигурацию в **Web UI** → REST-запрос через Ingress попадает в **Config API**. Других путей изменения нет.
2. Config API проверяет права и схему, затем **в одной транзакции** PostgreSQL записывает новую версию, запись аудита и событие в таблицу `outbox`.
3. **Outbox Relay** забирает событие из `outbox`, публикует его в топик Kafka `config.events` и обновляет снимок в Redis.
4. Каждый **узел доставки** читает все партиции топика и обновляет индекс версий в памяти.
5. Узел рассылает событие всем подписчикам этого namespace по открытым **gRPC-стримам**; Go SDK применяет изменение и отправляет `ack`.
6. При подключении (или переподключении) клиент сообщает известные ему версии и получает только недостающие — из Redis, при промахе — из PostgreSQL.

### Архитектурные принципы

- **Единая точка изменений.** Конфигурацию можно изменить только через Web UI → Config API, поэтому каждое изменение проходит одни и те же проверки прав и валидацию и попадает в аудит.
- **Разделение контуров.** Контур управления (Config API, PostgreSQL) отвечает за корректность и историю; контур доставки (узлы доставки, Redis) — за скорость и масштаб. Они связаны только через Kafka.
- **Событийная архитектура.** Kafka — единственный канал изменений между контурами; узлы доставки не обращаются к Config API.
- **Transactional Outbox.** Исключает рассинхронизацию «записали в БД, но не отправили в Kafka».
- **At-least-once + идемпотентность по версии.** Дубликаты допустимы и отбрасываются по монотонной версии.
- **Event-carried state transfer.** Событие несёт полное содержимое конфигурации, поэтому подписчикам не нужно обращаться за ним отдельно.
- **Stateless-узлы доставки.** Состояние восстанавливается из PostgreSQL/Redis и Kafka, поэтому узлы можно свободно добавлять и удалять.
- **Fail-static клиенты.** SDK хранит последнюю конфигурацию в памяти и на диске; недоступность платформы не ломает сервисы.

> Отличия от слайда 5 презентации: добавлены Outbox Relay (гарантированная публикация в Kafka) и Ingress; изменения вносятся только через Web UI (на слайде — «UI · CLI · CI/CD»). Поток данных остаётся тем же.

---

## 4. Компоненты

### 4.1 Web UI (интерфейс администратора)

**Назначение:** единственный способ изменить конфигурацию. CLI и GitOps-сценарии через CI/CD сознательно не используются (см. ADR-10).

| Экран | Возможности |
|---|---|
| Namespaces | список namespace и конфигураций, поиск, текущая версия и время изменения |
| Редактор | Monaco Editor с подсветкой JSON и проверкой по JSON Schema при вводе; сохранение с `expected_version` и комментарием |
| История | список версий: автор, комментарий, время; просмотр любой версии |
| Diff | сравнение двух версий бок о бок (Monaco DiffEditor) |
| Откат | выбор версии → предпросмотр diff → подтверждение |
| Feature flags | переключатели и процент раскатки для флагов |
| Аудит | журнал действий с фильтрами по namespace, автору и периоду |

| Аспект | Решение |
|---|---|
| Технология | React + TypeScript, сборка Vite; статика раздаётся nginx в отдельном поде `web-ui` |
| Связь с Config API | REST через Ingress на том же домене (`/` — UI, `/v1/*` — API), поэтому CORS не нужен |
| Клиент API | TypeScript-типы генерируются из OpenAPI-описания, построенного по тем же proto-файлам, — контракт UI и API не расходится |
| Вход | OIDC (Keycloak), Authorization Code + PKCE; JWT передаётся в Config API в заголовке `Authorization` |
| Права | UI скрывает действия, недоступные роли; окончательная проверка — в Config API |
| Конфликт правок | при `409 Conflict` UI показывает diff с новой версией и предлагает перенести правки |

### 4.2 Config API (контур управления)

**Назначение:** единственная точка записи конфигураций.

| Аспект | Решение |
|---|---|
| Интерфейсы | контракт описан как gRPC `ConfigService`; Web UI обращается к нему по REST через grpc-gateway |
| Валидация | структура запроса — protovalidate; содержимое — JSON Schema |
| Конкурентность | `expected_version` в запросе; при несовпадении — `409 Conflict` / `ABORTED` |
| Транзакция записи | `UPDATE configs SET current_version = current_version + 1 WHERE current_version = $expected` → `INSERT config_versions` → `INSERT audit_log` → `INSERT outbox` (триггер вызывает `pg_notify('outbox')`) → `COMMIT` |
| Чтение | текущая версия — из Redis, история — из PostgreSQL (реплика) |
| Авторизация | JWT (OIDC), RBAC на уровне namespace: `viewer`, `editor`, `admin` |
| Масштабирование | stateless, 2–4 реплики, HPA по CPU |

### 4.3 Outbox Relay

**Назначение:** гарантированная доставка событий из PostgreSQL в Kafka и Redis.

| Аспект | Решение |
|---|---|
| Пробуждение | `LISTEN outbox` (мгновенно после коммита) + страховочный опрос каждые 100 мс |
| Чтение | пакетами: `SELECT … FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED` |
| Публикация | idempotent producer, `acks=all`, ключ сообщения = namespace |
| Снимок | Lua-скрипт в Redis: записать, только если новая версия больше сохранённой (CAS) |
| Фиксация | `UPDATE outbox SET published_at = now()`; при сбое событие публикуется повторно — это безопасно |
| Порядок | одна активная реплика (лидер по `pg_try_advisory_lock`), вторая в горячем резерве |
| Очистка | опубликованные записи старше 7 дней удаляются фоновой задачей |

### 4.4 Apache Kafka (шина событий)

| Параметр | Значение | Обоснование |
|---|---|---|
| Режим | KRaft, 3 брокера (без ZooKeeper) | актуальная архитектура Kafka 4.x |
| Топик | `config.events` | один топик для всех изменений |
| Партиции | 6 | изменений мало; партиции нужны для отказоустойчивости, не для пропускной способности |
| Ключ | `namespace` | порядок изменений внутри namespace |
| Репликация | `replication.factor=3`, `min.insync.replicas=2` | переживает потерю одного брокера без потерь |
| Хранение | `retention.ms` = 7 дней, `cleanup.policy=delete` | повторное чтение и отладка |
| Формат | Protobuf `ConfigEvent`, заголовки — W3C trace context | компактность, сквозная трассировка |

### 4.5 Узлы доставки (контур доставки)

**Назначение:** держать открытые стримы подписчиков и рассылать им изменения.

**Модель потребления — broadcast:** каждый узел читает **все** партиции топика напрямую, без общей consumer group. Поэтому клиент может подключиться к любому узлу, а балансировщику не нужно знать о namespace.

**Внутреннее устройство:**

| Модуль | Ответственность |
|---|---|
| Kafka consumer | чтение всех партиций (franz-go), офсеты не коммитятся — при старте позиция определяется заново |
| Индекс версий | `map[namespace]map[key]version` в памяти — последняя версия каждого ключа |
| Реестр подписок | `namespace → набор подписчиков`; подписчик = стрим + ограниченная очередь |
| Fan-out hub | сериализует событие **один раз** (`grpc.PreparedMsg`) и раскладывает по очередям подписчиков |
| Writer стрима | отдельная горутина на стрим, вызывает `stream.Send` |
| Кэш содержимого | LRU горячих версий + `singleflight` для объединения одновременных запросов в Redis/PostgreSQL |

**Алгоритм старта:**
1. Запомнить конечные офсеты всех партиций.
2. Загрузить индекс версий из PostgreSQL (`SELECT namespace, key, current_version FROM configs`).
3. Читать Kafka с запомненных офсетов; события с версией ≤ версии в индексе отбрасываются.
4. Перевести readiness-probe в `ready` и принимать стримы.

Порядок «сначала офсеты, потом снимок» гарантирует, что ни одно событие не потеряется в зазоре между шагами 1 и 2.

**Медленные клиенты:** очередь подписчика ограничена (64 сообщения). При переполнении включается **coalescing** — для каждого ключа хранится только последняя версия, промежуточные не нужны. Если клиент не читает дольше таймаута, стрим закрывается с сигналом `RESYNC`.

### 4.6 Go SDK (клиентская библиотека)

```go
client, err := configclient.New(ctx, configclient.Options{
	Endpoint:  "dns:///delivery.config-platform.svc:9090",
	Namespace: "payments.prod",
	Token:     os.Getenv("CONFIG_TOKEN"),
	CacheDir:  "/var/cache/config-platform",
})
if err != nil {
	return err
}

limits := configclient.Bind[RateLimits](client, "rate-limits")
limits.OnChange(func(prev, next RateLimits) { limiter.Update(next) })

if client.Flags().IsEnabled("new-checkout") {
	runNewCheckout()
}
```

| Функция | Реализация |
|---|---|
| Локальный кэш | в памяти (`atomic.Pointer`) + файл на диске для холодного старта без платформы |
| Подписка | один gRPC-стрим на экземпляр сервиса, все ключи namespace мультиплексируются в нём |
| Возобновление | при переподключении отправляет `known_versions` — получает только разницу |
| Переподключение | экспоненциальный backoff 100 мс → 30 с с full jitter; client-side round-robin по узлам |
| Идемпотентность | событие с версией ≤ применённой игнорируется |
| Типизация | `Bind[T]` — генерик-обёртка с декодированием JSON и валидацией |
| Колбэки | `OnChange` вызываются последовательно, паника в колбэке не роняет SDK |
| Подтверждения | `ack(key, version)` после применения — для метрики задержки и статуса раскатки |
| Метрики | `sdk_apply_latency_seconds`, `sdk_reconnects_total`, `sdk_config_version` |

### 4.7 PostgreSQL

Источник истины: конфигурации, история версий, схемы, аудит, outbox. Развёртывание — CloudNativePG: primary + синхронная реплика, автоматический failover. Чтение истории и fallback узлов доставки идут на реплику.

### 4.8 Redis

Кэш актуальных снимков для быстрого старта клиентов и защиты PostgreSQL от «шторма» переподключений.

| Ключ | Значение |
|---|---|
| `cfg:{ns}:{key}` | `{version, revision, content, hash}` |
| `rev:{ns}` | последняя ревизия namespace |

Redis — **не** источник истины: при потере данных он заполняется заново из PostgreSQL. Запись — только через Lua-CAS по версии, поэтому устаревшее значение не может перезаписать новое.

---

## 5. Модель данных и версионирование

Схема реализована миграциями [migrations](../migrations), запросы — в [internal/storage/postgres/queries](../internal/storage/postgres/queries).

```mermaid
erDiagram
    NAMESPACES ||--o{ CONFIGS : contains
    CONFIGS ||--|{ CONFIG_VERSIONS : has
    CONFIGS ||--|| CONFIG_VERSIONS : "current_version"
    CONFIG_VERSIONS |o--o| CONFIG_VERSIONS : "restored_from"
    NAMESPACES ||--o{ SCHEMAS : defines
    SCHEMAS |o--o{ CONFIGS : validates
    NAMESPACES ||--o{ AUDIT_LOG : records

    NAMESPACES {
        bigint id PK
        text name UK "service.env"
        text description
        timestamptz created_at
    }
    CONFIGS {
        bigint id PK
        bigint namespace_id FK
        text key "UK with namespace_id"
        text kind "json | feature_flag"
        bigint current_version FK "deferred"
        bigint schema_id FK "same namespace"
        timestamptz created_at
        timestamptz updated_at
        timestamptz deleted_at
    }
    CONFIG_VERSIONS {
        bigint config_id PK
        bigint version PK
        bigint revision UK "identity"
        text change_type "created | updated | rolled_back | deleted"
        jsonb content "NULL for deleted"
        text content_hash
        text author
        text comment
        bigint restored_from FK "less than version"
        timestamptz created_at
    }
    SCHEMAS {
        bigint id PK
        bigint namespace_id FK
        text name "UK with namespace_id, version"
        int version
        jsonb json_schema
        text author
        timestamptz created_at
    }
    AUDIT_LOG {
        bigint id PK
        bigint namespace_id FK
        text actor
        text action
        text target
        bigint version
        jsonb diff "JSON Patch"
        text comment
        timestamptz created_at
    }
    OUTBOX {
        bigint id PK
        text aggregate_key "namespace"
        text event_type
        bytea payload "ConfigEvent"
        jsonb headers "trace context"
        timestamptz created_at
        timestamptz published_at
    }
```

### Правила версионирования

- **`version`** — монотонный номер версии конкретной конфигурации (1, 2, 3, …). Конкурентные записи одного ключа сериализуются условием `WHERE current_version = $expected`, поэтому версии ключа выдаются строго по порядку фиксации.
- **`revision`** — глобальный монотонный счётчик (identity-колонка), упорядочивает изменения в системе, как ревизия в etcd. Значение выдаётся при вставке, поэтому транзакции разных ключей могут фиксироваться не в порядке ревизий; идемпотентность доставки опирается на `version`, а не на `revision`.
- Версии **неизменяемы**: строки `config_versions` никогда не обновляются и не удаляются — это обеспечивает триггер `forbid_mutation()` (так же защищены `schemas` и `audit_log`).
- **Откат = новая версия** с содержимым старой (`change_type = 'rolled_back'`, `restored_from` указывает источник). Номер версии всегда растёт, поэтому клиентам не нужна отдельная логика отката.
- Удаление — мягкое (`deleted_at`) и тоже порождает новую версию с `change_type = 'deleted'` и пустым содержимым.
- **Вид конфигурации** (`kind`) задаётся при создании: `json` — произвольный документ, опционально со схемой; `feature_flag` — флаг со встроенной схемой (ADR-11).
- **Схемы** версионируются по имени внутри namespace; конфигурация ссылается на конкретную версию схемы того же namespace.

Инварианты закреплены ограничениями и триггерами PostgreSQL (ADR-14): `current_version` ссылается на существующую версию (отложенный внешний ключ), у удалённой версии нет содержимого, откат ссылается на более раннюю версию, форматы namespace и ключей совпадают с правилами protovalidate.

---

## 6. Контракты API и схема событий

### 6.1 Protobuf

Контракты — пакет `configplatform.v1` в [api/proto/configplatform/v1](../api/proto/configplatform/v1):

| Файл | Содержимое |
|---|---|
| `events.proto` | `ConfigEvent` — событие в Kafka и в Watch-стриме; перечисления `ConfigKind`, `ChangeType` |
| `watch.proto` | `WatchService.Watch` — двунаправленный стрим подписки |
| `config.proto` | `ConfigService` — API управления с HTTP-аннотациями для grpc-gateway |

Правила валидации запросов (форматы namespace и ключей, размер содержимого до 1 МБ, диапазоны версий, размер страниц) описаны в самих proto-файлах аннотациями protovalidate и проверяются интерсептором до вызова обработчика. Из proto генерируются Go-код (модуль `api`), REST-шлюз и OpenAPI 3 для Web UI (`api/gen/openapi/openapi.yaml`).

Схема событий и протокол подписки (без аннотаций валидации):

```protobuf
enum ConfigKind {
  CONFIG_KIND_UNSPECIFIED = 0;
  CONFIG_KIND_JSON = 1;
  CONFIG_KIND_FEATURE_FLAG = 2;
}

enum ChangeType {
  CHANGE_TYPE_UNSPECIFIED = 0;
  CHANGE_TYPE_CREATED = 1;
  CHANGE_TYPE_UPDATED = 2;
  CHANGE_TYPE_ROLLED_BACK = 3;
  CHANGE_TYPE_DELETED = 4;
}

message ConfigEvent {
  string event_id = 1;
  ChangeType change_type = 2;
  string namespace = 3;
  string key = 4;
  ConfigKind kind = 5;
  int64 version = 6;
  int64 revision = 7;
  bytes content = 8;
  string content_hash = 9;
  string author = 10;
  google.protobuf.Timestamp created_at = 11;
}

service WatchService {
  rpc Watch(stream WatchRequest) returns (stream WatchResponse);
}

message WatchRequest {
  oneof kind {
    Subscribe subscribe = 1;
    Unsubscribe unsubscribe = 2;
    Ack ack = 3;
  }
}

message Subscribe {
  string namespace = 1;
  repeated string keys = 2;
  map<string, int64> known_versions = 3;
}

message WatchResponse {
  oneof kind {
    ConfigEvent snapshot = 1;
    ConfigEvent update = 2;
    Heartbeat heartbeat = 3;
    SyncComplete sync_complete = 4;
    Resync resync = 5;
  }
}

message SyncComplete {
  string namespace = 1;
  int64 revision = 2;
}

message Resync {
  ResyncReason reason = 1;
  string message = 2;
}
```

Решения, принятые при проектировании контрактов:

- `SyncComplete` отмечает конец начальной синхронизации подписки — по нему SDK понимает, что локальный кэш актуален и `New()` может вернуть управление.
- Причина `Resync` — перечисление (`SLOW_CONSUMER`, `SHUTTING_DOWN`), а не строка, чтобы SDK мог по-разному реагировать на причины.
- В `ConfigService` содержимое передаётся как JSON-строка, в `ConfigEvent` — как байты (ADR-15).
- Каждый RPC имеет собственные типы запроса и ответа (`GetConfigResponse`, `RollbackResponse`, …) — этого требует `buf lint` и это позволяет расширять ответы без нарушения совместимости.

### 6.2 REST (через grpc-gateway, используется Web UI)

| Метод | Путь | RPC |
|---|---|---|
| `POST` | `/v1/namespaces` | `CreateNamespace` |
| `GET` | `/v1/namespaces?query=&pageSize=&pageToken=` | `ListNamespaces` |
| `GET` | `/v1/namespaces/{name}` | `GetNamespace` |
| `GET` | `/v1/namespaces/{ns}/configs?kind=&query=&showDeleted=` | `ListConfigs` |
| `PUT` | `/v1/namespaces/{ns}/configs/{key}` | `PutConfig` |
| `GET` | `/v1/namespaces/{ns}/configs/{key}?version=` | `GetConfig` |
| `GET` | `/v1/namespaces/{ns}/configs/{key}/versions` | `ListVersions` |
| `GET` | `/v1/namespaces/{ns}/configs/{key}/diff?fromVersion=&toVersion=` | `DiffVersions` |
| `POST` | `/v1/namespaces/{ns}/configs/{key}:rollback` | `Rollback` |
| `DELETE` | `/v1/namespaces/{ns}/configs/{key}?expectedVersion=&comment=` | `DeleteConfig` |
| `POST` | `/v1/namespaces/{ns}/configs/{key}:validate` | `ValidateConfig` |
| `PUT` | `/v1/namespaces/{ns}/schemas/{name}` | `PutSchema` |
| `GET` | `/v1/namespaces/{ns}/schemas/{name}?version=` | `GetSchema` |
| `GET` | `/v1/namespaces/{ns}/schemas` | `ListSchemas` |
| `GET` | `/v1/audit?namespace=&actor=&action=&startTime=&endTime=` | `ListAudit` |

Совместимость контрактов проверяется в CI через `buf breaking`; соответствие REST-маршрутов RPC — контрактными тестами (`internal/contract`).

---

## 7. Ключевые сценарии

### 7.1 Изменение конфигурации (горячий путь)

```mermaid
sequenceDiagram
    autonumber
    actor Admin as Администратор
    participant UI as Web UI
    participant API as Config API
    participant PG as PostgreSQL
    participant R as Outbox Relay
    participant K as Kafka
    participant RD as Redis
    participant D as Узел доставки
    participant S as Сервис (Go SDK)

    Admin->>UI: изменить конфигурацию и сохранить
    UI->>UI: проверка по JSON Schema в редакторе
    UI->>API: PUT /v1/namespaces/ns/configs/key (content, expected_version, JWT)
    API->>API: RBAC и валидация по JSON Schema
    API->>PG: BEGIN, версия v+1, audit, outbox, NOTIFY, COMMIT
    PG-->>API: OK (version, revision)
    API-->>UI: 200 OK, version = v+1
    UI-->>Admin: сохранено, версия v+1
    PG--)R: NOTIFY outbox
    R->>PG: SELECT ... FOR UPDATE SKIP LOCKED
    R->>K: produce ConfigEvent (key = namespace, acks=all)
    K-->>R: ack
    R->>RD: записать снимок, если версия новее (Lua CAS)
    R->>PG: UPDATE outbox SET published_at
    K--)D: fetch (каждый узел читает все партиции)
    D->>D: обновить индекс версий, fan-out подписчикам namespace
    D--)S: WatchResponse.update (v+1)
    S->>S: проверить версию, обновить кэш, вызвать OnChange
    S-->>D: Ack (v+1)
```

### 7.2 Подключение и переподключение клиента

```mermaid
sequenceDiagram
    participant S as Сервис (Go SDK)
    participant D as Узел доставки
    participant RD as Redis
    participant PG as PostgreSQL

    S->>S: загрузить файловый кэш (fail-static)
    S->>D: Watch: Subscribe(namespace, known_versions)
    D->>D: зарегистрировать подписчика (новые события копятся в очереди)
    loop для каждого ключа, где версия в индексе больше известной клиенту
        D->>RD: GET cfg:{ns}:{key}
        alt снимок актуален
            RD-->>D: content, version
        else промах или устаревший снимок
            D->>PG: SELECT текущей версии (реплика)
            PG-->>D: content, version
        end
        D-->>S: snapshot(key, version)
    end
    D-->>S: события из очереди (дубликаты отброшены по версии)
    Note over S,D: далее поток update и heartbeat, SDK отвечает ack
```

Регистрация подписчика выполняется **до** чтения снимка: событие, пришедшее в этот момент, попадёт в очередь, а возможный дубликат отбросится по версии.

### 7.3 Откат

В Web UI администратор открывает историю `payments.prod / rate-limits`, выбирает версию 41, проверяет diff и подтверждает откат → UI вызывает `POST /v1/namespaces/payments.prod/configs/rate-limits:rollback` с `to_version = 41` → Config API читает версию 41 → создаёт версию N+1 с тем же содержимым и `restored_from = 41` → далее обычный горячий путь из 7.1. Для подписчиков откат неотличим от обычного изменения.

### 7.4 Отказ узла доставки

```mermaid
sequenceDiagram
    participant S as Сервисы (около 5 000 стримов)
    participant D1 as Узел доставки 1
    participant D2 as Узлы доставки 2..N
    participant RD as Redis

    D1--xS: обрыв соединений (отказ пода)
    S->>S: продолжать работу на локальном кэше
    S->>S: backoff со случайной задержкой (full jitter)
    S->>D2: Watch(known_versions)
    D2->>RD: снимки только изменившихся ключей (singleflight)
    D2-->>S: недостающие версии
```

### 7.5 Отказы инфраструктуры

| Отказ | Поведение системы |
|---|---|
| Kafka недоступна | Config API продолжает принимать изменения, события копятся в `outbox`; доставка возобновится автоматически |
| PostgreSQL primary | запись недоступна до failover (секунды); доставка и чтение работают из Redis и памяти узлов |
| Redis недоступен | узлы доставки читают снимки из PostgreSQL (реплики); растёт задержка подключения, но не доставки |
| Узел доставки | клиенты переподключаются к другим узлам и получают пропущенные версии |
| Вся платформа | сервисы работают на последней конфигурации из памяти или файла (fail-static) |

---

## 8. Гарантии согласованности и надёжности

| Гарантия | Как обеспечивается |
|---|---|
| Изменение не теряется после ответа `200 OK` | версия и outbox в одной транзакции; Kafka `acks=all`, `min.insync.replicas=2` |
| Нет «записали в БД, но не отправили» | Transactional Outbox вместо двойной записи |
| Порядок внутри namespace | ключ сообщения = namespace → одна партиция; одна активная реплика relay |
| Дубликаты безопасны | доставка at-least-once; применение идемпотентно по монотонной версии |
| Нет пропуска при подписке | регистрация подписчика до чтения снимка |
| Нет пропуска при старте узла | офсеты фиксируются до загрузки индекса |
| Устаревший кэш не перезаписывает новый | Lua-CAS в Redis; сравнение с индексом версий узла |
| Все экземпляры сходятся к одной версии | конечная согласованность с ограниченной задержкой (цель p99 < 1 с) |

---

## 9. Производительность и масштабирование

### 9.1 Бюджет задержки (p99 < 1 с)

| Этап | Бюджет | Настройки |
|---|---|---|
| Config API: валидация + коммит PostgreSQL | ≤ 50 мс | пул соединений pgx |
| Outbox Relay: пробуждение и чтение пакета | ≤ 30 мс | `LISTEN/NOTIFY` |
| Публикация в Kafka | ≤ 50 мс | `linger.ms=5`, `acks=all` |
| Получение узлом доставки | ≤ 100 мс | `fetch.max.wait.ms=50` |
| Fan-out на 5 000 стримов узла | ≤ 200 мс | `PreparedMsg`, неблокирующие очереди |
| Сеть и применение в SDK | ≤ 50 мс | — |
| **Итого** | **≤ 480 мс** | двукратный запас до цели 1 с |

### 9.2 Оценка ёмкости

- Один стрим ≈ 2 горутины + буферы HTTP/2 и очередь ≈ **30–60 КБ** → 10 000 стримов ≈ 0,3–0,6 ГБ. Значение уточняется нагрузочным тестом.
- Целевая плотность — **до 5 000 стримов на узел**; для 10 000 подписок нужно 3 узла (с запасом на отказ одного).
- Число подписок = число экземпляров сервисов: SDK открывает один стрим на экземпляр и мультиплексирует в нём все ключи.

### 9.3 Приёмы оптимизации

| Приём | Эффект |
|---|---|
| `grpc.PreparedMsg` | событие сериализуется один раз, а не N раз |
| Очередь на подписчика + отдельная горутина записи | медленный клиент не тормозит остальных |
| Coalescing | при перегрузке клиент получает только последнюю версию ключа |
| `singleflight` + LRU содержимого | 5 000 одновременных подписок на один namespace = 1 запрос в Redis |
| Full jitter при переподключении | нет синхронного «шторма» после отказа узла |
| Rate limit новых стримов на узел | защита узла при массовом переподключении |

### 9.4 Балансировка долгоживущих gRPC-соединений

L4-балансировщик Kubernetes распределяет **соединения**, а не запросы, поэтому после масштабирования новые узлы остаются пустыми. Решения:

- headless Service + client-side балансировка (`dns:///…`, политика `round_robin`) в SDK;
- `MaxConnectionAge` ≈ 15 мин и `MaxConnectionAgeGrace` на сервере — соединения периодически пересоздаются и перераспределяются;
- graceful shutdown: при `SIGTERM` узел снимает readiness, отправляет `GOAWAY` и дожидается переподключения клиентов.

### 9.5 Автомасштабирование

- `config-api` — HPA по CPU.
- `delivery-node` — KEDA по метрике Prometheus `delivery_active_streams` (цель — 4 000 на под).

---

## 10. Безопасность

| Область | Решение |
|---|---|
| Транспорт | TLS на Ingress (cert-manager); mTLS между сервисами — расширение |
| Аутентификация администраторов | вход в Web UI через OIDC (Keycloak, Authorization Code + PKCE) → JWT |
| Веб-безопасность | UI и API на одном домене (без CORS), CSP-заголовки, короткоживущие токены доступа |
| Аутентификация сервисов | токены сервисов с правом чтения конкретных namespace; mTLS — расширение |
| Авторизация | RBAC на уровне namespace: `viewer`, `editor`, `admin` |
| Аудит | неизменяемый журнал: автор, действие, diff, время |
| Kafka, PostgreSQL, Redis | SASL/SCRAM + TLS для Kafka; пароли — в Kubernetes Secrets |
| Защита API | rate limit на запись, ограничение размера конфигурации (1 МБ) |
| Секреты | вне области работы; чувствительные поля маскируются в аудите и логах |

---

## 11. Наблюдаемость

### Метрики

| Компонент | Метрики |
|---|---|
| Config API | `config_api_requests_total{method,code}`, `config_api_request_duration_seconds` |
| Outbox Relay | `outbox_pending_events`, `outbox_lag_seconds`, `outbox_publish_duration_seconds` |
| Узлы доставки | `delivery_active_streams`, `delivery_events_consumed_total`, `delivery_fanout_duration_seconds`, `delivery_coalesced_total`, `delivery_kafka_lag` |
| SDK | `sdk_apply_latency_seconds` (end-to-end), `sdk_reconnects_total`, `sdk_config_version` |
| Инфраструктура | экспортеры Strimzi (Kafka), CloudNativePG, redis_exporter |

### Дашборды Grafana

1. **Горячий путь** — гистограмма задержки end-to-end (p50/p95/p99), задержка по этапам.
2. **Узлы доставки** — стримы на узел, fan-out, CPU и память, лаг Kafka.
3. **Контур управления** — RPS и ошибки API, размер outbox.
4. **Инфраструктура** — Kafka, PostgreSQL, Redis.

### Алерты

- p99 задержки доставки > 1 с в течение 5 мин;
- `outbox_lag_seconds` > 5 с;
- рост лага потребителя Kafka на узле доставки;
- `delivery_active_streams` > 90 % от целевой ёмкости.

### Трейсы и логи

OpenTelemetry: trace context передаётся из Config API через заголовки Kafka до узла доставки — один трейс показывает весь путь изменения. Логи — `log/slog` в JSON, сбор в Loki.

---

## 12. Развёртывание

```mermaid
flowchart LR
    admin["Администратор (браузер)"]

    subgraph k8s["Kubernetes-кластер"]
        ing["Ingress NGINX + cert-manager"]
        subgraph app["namespace: config-platform"]
            webui["web-ui: nginx + React ×2"]
            api["config-api ×2..4, HPA"]
            relay["outbox-relay ×2, active/standby"]
            dn["delivery-node ×3..N, KEDA"]
            dsvc["Service delivery (headless)"]
        end
        subgraph data["namespace: data"]
            kafka["Kafka (Strimzi) ×3, KRaft"]
            pg["PostgreSQL (CloudNativePG): primary + replica"]
            redis["Redis Sentinel ×3"]
        end
        subgraph mon["namespace: monitoring"]
            prom["Prometheus"]
            graf["Grafana"]
        end
        subgraph svcs["namespace: services"]
            apps["Сервисы с Go SDK"]
        end
    end

    admin --> ing
    ing --> webui
    ing --> api
    api --> pg
    relay --> pg
    relay --> kafka
    relay --> redis
    kafka --> dn
    dn --> redis
    dn -.-> pg
    apps --> dsvc --> dn
    prom -.-> api
    prom -.-> relay
    prom -.-> dn
    graf --> prom
```

### Ресурсы стенда (прототип)

| Компонент | Тип | Реплики | Запросы ресурсов |
|---|---|---|---|
| `web-ui` | Deployment (nginx со статикой) | 2 | 50m CPU / 64 Mi |
| `config-api` | Deployment + HPA | 2–4 | 200m / 256 Mi |
| `outbox-relay` | Deployment | 2 (1 активная) | 100m / 128 Mi |
| `delivery-node` | Deployment + KEDA, PDB `minAvailable: 2` | 3–N | 500m / 512 Mi |
| Kafka | Strimzi, KRaft | 3 | 1 CPU / 2 Gi |
| PostgreSQL | CloudNativePG | 1 + 1 | 500m / 1 Gi |
| Redis | Sentinel | 3 | 100m / 256 Mi |
| Мониторинг | kube-prometheus-stack, Loki | — | — |

### Окружения

| Окружение | Состав | Назначение |
|---|---|---|
| Локальное | Docker Compose: Kafka (1 брокер), PostgreSQL, Redis, все сервисы | разработка и интеграционные тесты |
| Стенд | kind / minikube или облачный кластер, Helm-чарт | нагрузочное тестирование и демонстрация |

Образы — multi-stage Docker-сборка, итоговый образ `distroless/static` (15–45 МБ в зависимости от сервиса). Манифесты — Helm-чарт `deploy/helm/config-platform`.

---

## 13. Стек технологий

### 13.1 Основной стек

| Слой | Технология | Версия | Назначение | Альтернативы и причина выбора |
|---|---|---|---|---|
| Язык | **Go** | 1.25+ | все серверные компоненты и SDK | Java/Kotlin — выше накладные расходы на соединение; Rust — дольше разработка. Горутины позволяют держать десятки тысяч стримов |
| Интерфейс администратора | **React + TypeScript** | 19 / 5.x | Web UI — единственный клиент управления | Vue, Angular. У React самая широкая экосистема готовых компонентов (Monaco, UI-киты) |
| Шина событий | **Apache Kafka** | 4.x (KRaft) | доставка событий между контурами | NATS JetStream, RabbitMQ. Kafka: надёжный журнал, повторное чтение, порядок в партиции |
| Хранилище | **PostgreSQL** | 17+ | конфигурации, версии, аудит, outbox | etcd/Consul — нет SQL, лимиты размера; PostgreSQL даёт ACID, JSONB, `LISTEN/NOTIFY` |
| Кэш | **Redis** | 7.4+ (или Valkey 8) | снимки актуальных конфигураций | Memcached — нет Lua и атомарных CAS |
| RPC | **gRPC + Protobuf** | — | API и потоковая доставка | WebSocket/SSE, long polling. gRPC: HTTP/2-мультиплексирование, типизированные контракты, flow control |
| REST-шлюз | grpc-gateway | v2 | REST для Web UI из proto-описаний | ручные HTTP-обработчики |
| Оркестрация | **Kubernetes** + Helm | 1.30+ / 3.x | развёртывание и масштабирование | Docker Swarm, Nomad |
| Метрики | **Prometheus + Grafana** | — | метрики, дашборды, алерты | VictoriaMetrics |
| Трейсы | OpenTelemetry + Jaeger | — | сквозная трассировка через Kafka | Zipkin |
| Логи | `log/slog` + Loki | — | структурные JSON-логи | zap, zerolog |
| Нагрузочные тесты | **k6** + собственный Go-генератор | — | нагрузка на API и стримы | Gatling, ghz |

### 13.2 Библиотеки Go

| Задача | Библиотека |
|---|---|
| gRPC | `google.golang.org/grpc`, `google.golang.org/protobuf` |
| Генерация и линтинг proto | `buf` (`buf generate`, `buf lint`, `buf breaking`) |
| Валидация запросов | `buf.build/go/protovalidate` |
| Kafka | `github.com/twmb/franz-go` — чистый Go без cgo, idempotent producer, высокая производительность |
| PostgreSQL | `github.com/jackc/pgx/v5` + `sqlc` (генерация типобезопасного кода из SQL) |
| Миграции | `github.com/pressly/goose/v3` |
| Redis | `github.com/redis/go-redis/v9` |
| JSON Schema | `github.com/santhosh-tekuri/jsonschema/v6` |
| OIDC/JWT | `github.com/coreos/go-oidc/v3`, `github.com/golang-jwt/jwt/v5` |
| Конфигурация сервисов | `github.com/caarlos0/env/v11` |
| Метрики | `github.com/prometheus/client_golang` |
| Трейсы | `go.opentelemetry.io/otel` |
| Конкурентность | `golang.org/x/sync` (`singleflight`, `errgroup`) |
| Тесты | `testing`, `github.com/stretchr/testify`, `github.com/testcontainers/testcontainers-go` |

### 13.3 Инфраструктура и инструменты

| Задача | Инструмент |
|---|---|
| Kafka в Kubernetes | Strimzi Operator |
| PostgreSQL в Kubernetes | CloudNativePG |
| Автомасштабирование по метрикам | KEDA |
| Сертификаты | cert-manager |
| Ingress | ingress-nginx |
| Мониторинг | kube-prometheus-stack, Loki |
| CI | GitHub Actions: `buf lint`/`breaking`, проверка актуальности сгенерированного кода, `golangci-lint`, `go test -race` (интеграционные тесты в testcontainers), smoke-тест Docker Compose, сборка и публикация образов в GHCR |

### 13.4 Web UI

| Задача | Технология |
|---|---|
| Сборка | Vite |
| UI-кит | Ant Design |
| Запросы к API и кэширование | TanStack Query |
| Редактор и diff | Monaco Editor (`@monaco-editor/react`) |
| Типы и клиент API | `protoc-gen-openapi` (OpenAPI 3 из proto) → `openapi-typescript` + `openapi-fetch` |
| Вход по OIDC | `oidc-client-ts` |
| Маршрутизация | React Router |
| Тесты | Vitest, Playwright (e2e) |

---

## 14. Структура репозитория

Корень дерева — корень этого репозитория. Каталоги, помеченные «этап N», появятся на соответствующем этапе.

```text
config-platform/
├── api/                          Go-модуль .../api
│   ├── proto/configplatform/v1/
│   │   ├── config.proto
│   │   ├── watch.proto
│   │   └── events.proto
│   └── gen/
│       ├── go/configplatform/v1/ сгенерированный Go-код
│       └── openapi/openapi.yaml
├── cmd/
│   ├── config-api/
│   ├── outbox-relay/
│   ├── delivery-node/
│   ├── migrate/
│   └── loadgen/                  этап 8
├── internal/
│   ├── config/
│   ├── lifecycle/
│   ├── observability/
│   ├── rpc/
│   ├── configapi/
│   ├── validation/               этап 3
│   ├── auth/                     этап 3
│   ├── storage/postgres/
│   │   ├── queries/
│   │   └── db/                   код sqlc
│   ├── outbox/                   этап 4
│   ├── cache/redis/
│   ├── broker/kafka/
│   ├── delivery/
│   ├── contract/
│   └── testutil/pgtest/
├── sdk/go/configclient/          этап 5, отдельный Go-модуль
├── migrations/
├── deploy/
│   ├── docker-compose.yml
│   ├── helm/config-platform/     этап 7
│   └── grafana/dashboards/       этап 7
├── loadtest/                     этап 8
├── web/                          этап 6
├── docs/
│   ├── architecture.md           этот документ
│   ├── diagrams/
│   ├── adr/
│   └── steps/                    журнал выполненных шагов
├── tools/                        Go-модуль с закреплёнными версиями генераторов, sqlc, goose
├── scripts/smoke.sh
├── .github/workflows/ci.yml
├── buf.yaml
├── buf.gen.yaml
├── sqlc.yaml
├── Dockerfile
└── Makefile
```

| Каталог | Содержимое |
|---|---|
| `api` | контракты gRPC и схема событий — единый источник для сервера, SDK и типов Web UI; сгенерированный код в отдельном Go-модуле (ADR-12) |
| `cmd/*` | точки входа бинарников; `migrate` применяет миграции (в Kubernetes — Job перед обновлением), `loadgen` — генератор нагрузки на базе SDK |
| `internal/*` | бизнес-логика и инфраструктурный код, недоступные извне |
| `internal/contract` | контрактные тесты: правила protovalidate и соответствие REST-маршрутов RPC |
| `sdk/go/configclient` | отдельный Go-модуль, подключаемый сервисами |
| `web` | Web UI: React + TypeScript |
| `deploy` | Docker Compose, Helm-чарт, дашборды Grafana |
| `docs/adr` | архитектурные решения из раздела 18 |
| `tools` | версии protoc-плагинов, sqlc и goose; запуск через `go -C tools tool <name>` |

Модули связаны директивами `replace` в `go.mod` вместо `go.work`: `go mod tidy` не поддерживает workspace, а `replace` в корневом модуле не влияет на потребителей SDK.

---

## 15. План нагрузочного тестирования

### Инструменты

- **k6** (`k6/net/grpc`, REST) — нагрузка на Config API и стримы до нескольких тысяч.
- **`loadgen`** на Go (на базе SDK) — 10 000+ стримов с одной машины и точный замер задержки: генератор сам вносит изменение и сам фиксирует время получения, поэтому расхождение часов не влияет на результат.
- Prometheus + Grafana — сбор метрик системы во время прогонов.

### Сценарии

| ID | Сценарий | Параметры | Метрики | Критерий успеха |
|---|---|---|---|---|
| LT-1 | Масштаб подписок | 1k → 5k → 10k → 20k стримов, 1 изменение/с | p50/p95/p99 end-to-end, CPU и память узла | p99 < 1 с при 10k |
| LT-2 | Пропускная способность записи | 10 → 500 изменений/с напрямую в REST API (k6, без UI) | RPS, p99 API, `outbox_lag_seconds` | p99 API < 100 мс при 100 изм./с |
| LT-3 | Горизонтальное масштабирование | 1 / 2 / 4 узла доставки | макс. стримов при p99 < 1 с | рост ёмкости близок к линейному |
| LT-4 | Массовое переподключение | отказ узла с 5 000 стримов | время восстановления всех подписок, нагрузка на Redis | восстановление < 30 с, без пропуска версий |
| LT-5 | Отказ брокера Kafka | остановка 1 из 3 брокеров под нагрузкой | потерянные события, задержка | 0 потерь |
| LT-6 | Размер конфигурации | 1 КБ / 100 КБ / 1 МБ | p99, сетевой трафик | зависимость задержки от размера |
| LT-7 | Длительная нагрузка | 10k стримов, 8 часов | утечки памяти и горутин | стабильное потребление ресурсов |

Результаты оформляются в отчёт `docs/loadtest-report.md` и в главу 4 пояснительной записки: графики задержки от числа подписок, ёмкости от числа узлов, времени восстановления.

---

## 16. План реализации

| Этап | Задача ВКР | Содержание | Результат |
|---|---|---|---|
| 0. Анализ | 01 | сравнение etcd, Consul, Spring Cloud Config, Apollo; требования | глава 1, таблица сравнения, FR/NFR |
| 1. Проектирование | 02 | proto-контракты, модель данных, схема событий, ADR | глава 2, этот документ, `api/proto`, `migrations` |
| 2. Каркас | — | монорепозиторий, buf, sqlc, Docker Compose, CI | сборка и тесты в CI |
| 3. Config API | 03 | CRUD, версии, валидация, откат, аудит, outbox | работающий контур управления |
| 4. Доставка | 04 | Outbox Relay, узел доставки, протокол Watch | изменение доходит до тестового клиента |
| 5. Go SDK | 05 | кэш, переподключение, `Bind[T]`, флаги, fail-static | SDK с примерами и тестами |
| 6. Web UI | 03 | редактор, история, diff, откат, флаги, аудит, вход через OIDC | интерфейс администратора |
| 7. Эксплуатация | — | Helm-чарт, метрики, дашборды, KEDA | развёртывание в Kubernetes |
| 8. Нагрузочное тестирование | 06 | сценарии LT-1…LT-7, оптимизация узких мест | глава 4, отчёт |
| 9. Оформление | — | пояснительная записка, презентация, демонстрация | готовая ВКР |

Этапы 1 и 2 выполнены, текущее состояние — в [README.md](../README.md).

### Объём работ

| Обязательно (MVP) | Расширения |
|---|---|
| Config API + PostgreSQL + outbox | согласование изменений в UI (второй утверждающий) |
| Outbox Relay + Kafka | статус раскатки в UI по `ack` от SDK |
| Узлы доставки + gRPC Watch | mTLS между сервисами |
| Go SDK | KEDA-автомасштабирование |
| Web UI + вход через OIDC (Keycloak) | канареечная раскатка конфигураций по доле экземпляров |
| Docker Compose + Helm | мультирегиональность |
| Метрики + дашборд задержки | нагрузочные тесты LT-5…LT-7 |
| Нагрузочные тесты LT-1…LT-4 | |

### Предлагаемая структура пояснительной записки

1. **Анализ предметной области и существующих решений** — проблемы, аналоги, требования.
2. **Проектирование системы** — архитектура, модель данных, протоколы, гарантии согласованности, ADR.
3. **Реализация** — Config API, Outbox Relay, узлы доставки, Go SDK, Web UI, развёртывание.
4. **Тестирование и оценка** — функциональные и интеграционные тесты, нагрузочное тестирование, анализ результатов.

---

## 17. Риски и меры

| Риск | Мера |
|---|---|
| «Шторм» переподключений после отказа узла | full jitter в SDK, rate limit на узле, `singleflight`, снимки в Redis |
| Медленные клиенты тормозят рассылку | ограниченные очереди, coalescing, отключение с `RESYNC` |
| Неравномерная балансировка gRPC | client-side round-robin, `MaxConnectionAge` |
| Рассинхронизация БД и Kafka | Transactional Outbox |
| Нарушение порядка событий | ключ = namespace, одна активная реплика relay, версии |
| Недостаточно ресурсов для теста на 10k+ | генератор на отдельной машине, Go-генератор вместо k6 для стримов, явное описание стенда в отчёте |
| Web UI занимает много времени | готовый UI-кит (Ant Design), Monaco для редактора и diff, типы API генерируются из proto; минимальный набор экранов |
| Расширение объёма работ (мультирегион, согласование изменений) | MVP зафиксирован, расширения — только после этапа 8 |

---

## 18. Архитектурные решения (ADR)

| № | Решение | Рассмотренные альтернативы | Обоснование |
|---|---|---|---|
| ADR-1 | Kafka как шина между контурами | Redis Pub/Sub; PostgreSQL `LISTEN/NOTIFY` напрямую узлам | Pub/Sub без хранения теряет события при отключении; `NOTIFY` не масштабируется на N узлов и не даёт повторного чтения |
| ADR-2 | Transactional Outbox | двойная запись в БД и Kafka; CDC через Debezium | двойная запись теряет события при сбое; Debezium требует Kafka Connect — лишняя инфраструктура для прототипа |
| ADR-3 | Broadcast-потребление: каждый узел читает все партиции | общая consumer group с шардированием подписчиков по namespace | изменений мало, а подписчиков много; broadcast позволяет подключаться к любому узлу без маршрутизации |
| ADR-4 | gRPC bidirectional streaming | HTTP long polling (Consul, Apollo); WebSocket; SSE | один стрим на экземпляр, мультиплексирование HTTP/2, Protobuf, встроенный flow control, ack в обратном направлении |
| ADR-5 | At-least-once + идемпотентность по версии | exactly-once через транзакции Kafka | событие несёт состояние, а не дельту, поэтому повторное применение безопасно; транзакции усложняют код без выигрыша |
| ADR-6 | Полное содержимое в событии | событие-уведомление + запрос содержимого | при 10 000 подписчиков уведомление порождает 10 000 запросов за содержимым; конфигурации небольшие |
| ADR-7 | PostgreSQL как источник истины | etcd, Consul KV, MongoDB | реляционная история и аудит, JSONB, outbox в той же транзакции, зрелые операторы для Kubernetes |
| ADR-8 | Откат как новая версия | возврат указателя `current_version` назад | монотонность версий сохраняется — клиентам не нужна особая логика отката |
| ADR-9 | Fail-static SDK с файловым кэшем | отказ старта при недоступной платформе | платформа конфигураций не должна становиться единой точкой отказа для всех сервисов |
| ADR-10 | Web UI — единственный интерфейс изменений | CLI; GitOps через CI/CD | одна точка входа: одинаковые проверки прав, валидация и аудит для всех изменений; меньше объём работ. REST API остаётся, поэтому CLI можно добавить позже без изменений сервера |
| ADR-11 | Feature flags — конфигурации вида `feature_flag` со встроенной схемой | один документ флагов на namespace; отдельная подсистема | флаги получают версии, откат, аудит и доставку без отдельного кода; переключение разных флагов не конфликтует |
| ADR-12 | Сгенерированный код в отдельном Go-модуле `api`, коммитится в репозиторий | генерация при сборке; один модуль на всё | SDK не тянет зависимости сервера и подключается через `go get`; CI проверяет актуальность генерации |
| ADR-13 | SQL-first: миграции goose, запросы sqlc | ORM (GORM, ent); golang-migrate | SQL горячего пути (`SKIP LOCKED`, оптимистичная блокировка) пишется явно, ошибки запросов видны при генерации |
| ADR-14 | Инварианты модели данных в PostgreSQL | только проверки в коде | неизменяемость истории, ссылочная целостность версий и формат идентификаторов не зависят от корректности кода |
| ADR-15 | Содержимое: JSON-строка в API управления, байты в событиях | `bytes` везде; `google.protobuf.Value` | UI получает текст без base64; `Value` теряет точность `int64` |

Полные записи решений — в [docs/adr](adr/README.md).

---

## 19. Соответствие задачам ВКР

| Задача (слайд 3) | Разделы документа | Глава записки |
|---|---|---|
| 01. Анализ решений | 1, 2 | 1 |
| 02. Архитектура | 3, 5, 6, 8, 18 | 2 |
| 03. Сервис конфигураций | 4.1, 4.2, 4.3, 4.7, 7.1, 7.3 | 3 |
| 04. Подписка на изменения | 4.4, 4.5, 7.2, 7.4, 9 | 3 |
| 05. Клиентская библиотека | 4.6 | 3 |
| 06. Нагрузочное тестирование | 9.1, 9.2, 15 | 4 |
