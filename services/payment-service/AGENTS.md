# Payment Service — Milestone 3 Context

## Scope & Hexagonal Architecture
- Base package: `com.orderplatform.payment_service` organized into strict hexagonal layers (enforced by ArchUnit starting in Step 0b):
  - `domain`: pure Java domain model, value objects, domain exceptions, and domain invariants (zero Spring, JPA, Kafka, or Jackson imports).
  - `application`: inbound/outbound port interfaces and application use-case orchestration (no JPA entities or Kafka/HTTP client types).
  - `api`: inbound HTTP adapters (`GET /api/v1/payments/{orderId}`), response DTO `record`s, and error translation.
  - `infrastructure`: Kafka consumer/error-handling config, JSON Schema event validator/deserializer, currency-based payment provider adapters, and PostgreSQL/JPA persistence (`payments`, `processed_events`).
- **Milestone 3 Boundary**: Milestone 3 terminates at idempotent PostgreSQL persistence (`payments` + `processed_events`) and `GET /api/v1/payments/{orderId}`. Do **not** add an outgoing outbox table or publish payment domain events in Milestone 3.
- **Strict Service Isolation**: Zero code imports from `order-service` and zero shared domain modules; `payment-service` connects exclusively to `payments_db` (port `8082`).

## Payment Provider Strategy, Idempotency & Transaction Boundary
- **Strategy + Adapter Selection**: Select the outbound payment provider adapter dynamically by the ISO-4217 `currency` field from the consumed `order.created` (`v1`) event via a domain/application port + strategy registry.
- **Provider Idempotency Key**: Pass `eventId` / `orderId` to the payment provider adapter as the external idempotency key so retried provider invocations remain safe against double-charging.
- **Transaction Boundary (Critical)**:
  1. Check deduplication (`processed_events` / existing payment for `orderId`) in a read or short check before invoking any external provider.
  2. Execute external payment provider calls **strictly outside any open database transaction** (never hold a JDBC connection across provider I/O).
  3. Persist the resulting `payments` record and `processed_events` deduplication marker **atomically inside a single short database transaction**, handling concurrent/duplicate redeliveries cleanly via unique constraints (`order_id` on `payments`, `event_id` on `processed_events`).

## Kafka Consumer & Event Contract Validation
- **Topic & Consumer Settings**:
  - Source topic: `order.events` (partition key = `orderId` / `aggregateId`).
  - Dedicated consumer `group.id` (e.g., `payment-service`), explicit container `AckMode` (no auto-commit), and `spring.kafka.consumer.auto-offset-reset=earliest`.
- **Contract Validation**:
  - Validate incoming `order.created` payloads against `../../contracts/events/order-created.v1.schema.json` (JSON Schema Draft 2020-12) before invoking application use cases.
  - Use `BigDecimal` paired with explicit 3-letter uppercase currency codes for all monetary amounts.

## Retry & Dead-Letter Topic (DLT) Handling
- **Blocking Retry Pipeline**:
  - Configure `ErrorHandlingDeserializer` wrapping key/value deserializers so malformed bytes/JSON reach the container error handler rather than causing poison-pill poll loops.
  - Configure Spring Kafka `DefaultErrorHandler` backed by `DeadLetterPublishingRecoverer` with bounded backoff retries for transient failures and immediate DLT routing (non-retryable) for deserialization, schema validation, and permanent domain validation errors.
- **Custom DLT Destination & Partitioning**:
  - Use a custom destination resolver on `DeadLetterPublishingRecoverer` targeting `order.events.dlt` (lowercase `.dlt`, **not** Spring Kafka's default `.DLT` suffix), preserving the original partition/key when possible.
  - Ensure `order.events.dlt` is provisioned with **at least as many partitions** as `order.events`.

## Testing Conventions
- Unit tests (`*Test` / `*Tests`) run via Surefire without Docker (`.\mvnw.cmd test -q`).
- Integration tests (`*IT`) run via Failsafe (`.\mvnw.cmd verify`), MUST carry `@Tag("integration")`, and MUST reuse shared `static` singleton Testcontainers (`PostgreSQL` `postgres:17-alpine` + `Kafka` `apache/kafka:4.3.1`) to avoid repeated container startups and Spring context churn.
