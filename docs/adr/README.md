# Архитектурные решения (ADR)

| № | Решение | Статус |
|---|---|---|
| [ADR-1](0001-kafka-event-bus.md) | Kafka как шина событий между контурами | принято |
| [ADR-2](0002-transactional-outbox.md) | Transactional Outbox | принято |
| [ADR-3](0003-broadcast-consumption.md) | Broadcast-потребление: каждый узел читает все партиции | принято |
| [ADR-4](0004-grpc-bidirectional-streaming.md) | gRPC bidirectional streaming для доставки | принято |
| [ADR-5](0005-at-least-once-idempotency.md) | At-least-once и идемпотентность по версии | принято |
| [ADR-6](0006-event-carried-state.md) | Полное содержимое конфигурации в событии | принято |
| [ADR-7](0007-postgresql-source-of-truth.md) | PostgreSQL как источник истины | принято |
| [ADR-8](0008-rollback-as-new-version.md) | Откат как новая версия | принято |
| [ADR-9](0009-fail-static-sdk.md) | Fail-static SDK с файловым кэшем | принято |
| [ADR-10](0010-web-ui-single-entry-point.md) | Web UI — единственный интерфейс изменений | принято |
| [ADR-11](0011-feature-flags-as-configs.md) | Feature flags как конфигурации вида `feature_flag` | принято |
| [ADR-12](0012-api-module-and-generated-code.md) | Отдельный Go-модуль `api` и сгенерированный код в репозитории | принято |
| [ADR-13](0013-sql-first-goose-sqlc.md) | SQL-first доступ к данным: goose и sqlc | принято |
| [ADR-14](0014-database-level-invariants.md) | Инварианты модели данных на уровне PostgreSQL | принято |
| [ADR-15](0015-content-representation.md) | Представление содержимого: JSON-строка в API, байты в событиях | принято |

Формат записи: контекст, решение, рассмотренные альтернативы, последствия. Принятое решение не редактируется — его заменяет новое ADR со ссылкой на предыдущее.
