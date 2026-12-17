# Order Service — Context & Invariants

For shared repository rules and verification gates, follow root [`../../AGENTS.md`](../../AGENTS.md). For cross-service saga contracts, follow [`../../contracts/saga/order-payment.md`](../../contracts/saga/order-payment.md).

## Service Boundaries & Schema
- Base package: `com.orderplatform.order_service` (`domain`, `application`, `api`, `infrastructure`; hexagonal boundaries enforced by `HexagonalArchitectureTest` — zero Spring/JPA/Kafka annotations such as `@Transactional` in `domain` or `application`).
- Strict isolation: zero imports from `payment-service`, dedicated `orders_db`, port `8081`.
- Flyway migrations `V1`–`V6` are immutable (`orders`, `order_items`, `outbox_events`, `processed_events`, expiration/retention indexes in `V5`, keyset listing indexes in `V6`). Never modify applied migrations.
- Classpath event schemas are packaged from `../../contracts/events` via Maven `<resources>` (Docker builds must use the **repository root** as build context).

## Domain, REST API & Persistence Invariants
- `OrderStatus`: `CREATED`, `PAID`, `PAYMENT_FAILED`, `EXPIRED`. Keep `OrderResponse` minimal — do **not** add `paymentId`, `failureReason`, or `updatedAt`.
- `GET /api/v1/orders` uses keyset pagination ordered by `(created_at DESC, id DESC)`: truncate cursor timestamps to `ChronoUnit.MICROS` (PostgreSQL `TIMESTAMPTZ` precision), and return `400 ProblemDetail` on invalid `cursor`/`limit`/`status` without echoing raw untrusted input.
- `OrderJpaEntity` initializes `updated_at = created_at` (`CHECK (updated_at >= created_at)`).
- Payment-event state transitions run inside a short `@Transactional` `JdbcClient` adapter in `infrastructure.persistence`: `INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING`, `SELECT ... FOR UPDATE` on `orders`, pure domain/application checks (`BigDecimal.compareTo`), conditional `UPDATE orders SET status = :target, updated_at = GREATEST(created_at, :now) WHERE id = :id AND status = 'CREATED'`. Roll back on any DLT-bound exception.
- Expiration and retention workers run in bounded batches inside short per-batch transactions in `infrastructure.persistence`.

## Inbound `payment.events` Consumer & DLT
- Source topic: `payment.events` (`allow.auto.create.topics=false`, `ErrorHandlingDeserializer` wrapping `StrictUtf8StringDeserializer`).
- Reject duplicate required headers (`event-id`, `event-type`, `schema-version` count `!= 1` -> `InboundEventContractException` -> lowercase `payment.events.dlt` via custom destination resolver).
- Keep `DelegatingByTypeSerializer` (`String` + `byte[]`) wired via `DefaultKafkaProducerFactoryCustomizer` so poison-pill `byte[]` records route cleanly to `payment.events.dlt` without breaking outbox publishing.

## Testing Rules
- Test overrides live exclusively in `src/test/resources/config/application.properties` (overlay, so main consumer/error-handling properties are never shadowed). Keep background schedulers (outbox, expiration, retention) and `spring.kafka.listener.auto-startup` disabled by default in tests.
- Contract unit tests are dynamically parameterized over `contracts/events/examples/` (`valid*` pass, `invalid*` fail).
- Kafka/DB `*IT` tests carry `@Tag("integration")`, reuse shared `static` singleton Testcontainers, and pre-create `payment.events` (3 partitions) via `AdminClient` when needed.