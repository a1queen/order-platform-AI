# Order Service — Context & Milestone 4 Decisions

## Scope & Hexagonal Architecture
- Base package: `com.orderplatform.order_service` (port `8081`, owns `orders_db` exclusively; zero imports from `payment-service`).
- Strict hexagonal layers enforced by `HexagonalArchitectureTest`:
  - `domain`: pure Java domain model (`Order`, `OrderItem`, `OrderStatus`, `MonetaryAmount`, domain exceptions) — `java..` and `..domain..` only.
  - `application`: use cases, commands, events, and ports — `java..`, `..domain..`, `..application..` only (zero Spring/JPA/Kafka annotations such as `@Transactional`).
  - `api`: REST adapters (`POST /api/v1/orders`, `GET /api/v1/orders/{id}`), `OrderResponse` DTO, ProblemDetail error handling.
  - `infrastructure`: PostgreSQL/JPA/JDBC persistence (`orders`, `order_items`, `outbox_events`, `processed_events`), outbound outbox poller/publisher (`order.events`), and inbound Kafka consumer/DLT (`payment.events`, `payment.events.dlt`).

## Saga Specification
- The shared Order <-> Payment choreography contract (topics, headers, JSON Schemas, order state-machine matrix, failure/DLT matrix, and `CREATED` liveness gap) lives in [`../../contracts/saga/order-payment.md`](../../contracts/saga/order-payment.md).

## Service-Local Decisions (Milestone 4)
- **Order Status & REST API**:
  - `OrderStatus` expands from `CREATED` to `CREATED`, `PAID`, `PAYMENT_FAILED`.
  - `OrderResponse` expands **only** visible `status` values; do **not** add `paymentId`, `failureReason`, or `updatedAt` to `OrderResponse`.
- **Database Migrations (`V4+`) & Persistence**:
  - Existing `V1`–`V3` migrations are immutable (`V2` has no `CHECK` constraint on `orders.status`).
  - `V4__add_orders_updated_at_and_processed_events.sql` adds `orders.updated_at TIMESTAMPTZ NOT NULL` (backfilled from `created_at`, `CHECK (updated_at >= created_at)`), optional non-rigid `ck_orders_status_format CHECK (status ~ '^[A-Z][A-Z0-9_]{0,31}$')`, and `processed_events` (`event_id UUID PK`, `order_id`, `event_type`, `processed_at`).
  - `OrderJpaEntity` initializes `updated_at = created_at` on creation.
  - State transitions run inside a short `@Transactional` `JdbcClient` adapter in `infrastructure.persistence` (`INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING`, `SELECT ... FOR UPDATE` on `orders`, pure domain/application transition and `BigDecimal.compareTo` checks, conditional `UPDATE orders SET status = :target, updated_at = GREATEST(created_at, :now) WHERE id = :id AND status = 'CREATED'`), rolling back on any DLT-bound exception.
- **Inbound `payment.events` Consumer & DLT**:
  - Consumer settings: `group-id=order-service`, `@KafkaListener(id = "orderPaymentEventsListener", idIsGroup = false, ...)`, `ack-mode=record`, `enable-auto-commit=false`, `auto-offset-reset=earliest`, `spring.kafka.consumer.properties[allow.auto.create.topics]=false`, `ErrorHandlingDeserializer` wrapping `StrictUtf8StringDeserializer` for key and value, `max-poll-records=10`, `max.poll.interval.ms=300000`, graceful shutdown (`server.shutdown=graceful`, `spring.lifecycle.timeout-per-shutdown-phase=30s`, `order.kafka.shutdown-timeout=25s`).
  - Reject duplicate required headers (`event-id`, `event-type`, `schema-version` count `!= 1` -> `InboundEventContractException` -> `payment.events.dlt`).
  - Provision `payment.events.dlt` (3 partitions, RF 1) via `NewTopic` bean (`order.kafka.dlt-topic*`) and route via custom lowercase `.dlt` destination resolver.
  - Wire `DelegatingByTypeSerializer` (`String` + `byte[]`) via `DefaultKafkaProducerFactoryCustomizer` (removing redundant `spring.kafka.producer.key-serializer`/`value-serializer` properties) so poison-pill `byte[]` records publish cleanly to `payment.events.dlt` while keeping `KafkaOutboxEventSender` and all existing outbox tests green without edited assertions.
- **Packaging, Build Context & Test Configuration**:
  - `pom.xml` promotes `com.networknt:json-schema-validator:3.0.9` to `compile` scope, packages `../../contracts/events/*.schema.json` into `contracts/events` via `<resources>` (retaining `src/main/resources`), and exposes `../../contracts/events/examples/*.json` only via `<testResources>` (retaining `src/test/resources`, excluded from production JARs).
  - Because Maven `<resources>` reads `../../contracts/events`, Docker builds for `order-service` must use the **repository root** as the Docker build context.
  - Migrate `src/test/resources/application.properties` to an overlay at `src/test/resources/config/application.properties` containing only test overrides (`order.outbox.scheduling-enabled=false`, `spring.kafka.listener.auto-startup=false`) so main consumer/error-handling properties are not shadowed.
  - Contract unit tests are parameterized dynamically over `contracts/events/examples/` (`valid*` pass, `invalid*` fail).
  - Kafka `*IT` tests carry `@Tag("integration")`, reuse shared `static` Testcontainers, and explicitly pre-create `payment.events` (3 partitions) via `AdminClient`.
