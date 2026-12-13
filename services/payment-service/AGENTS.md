# Payment Service — Milestone 3 Context

## Scope & Hexagonal Architecture
- Base package: `com.orderplatform.payment_service` organized into strict hexagonal layers (enforced by ArchUnit starting in Step 0b):
  - `domain`: pure Java domain model, value objects, domain exceptions, and domain invariants (zero Spring, JPA, Kafka, or Jackson imports).
  - `application`: inbound/outbound port interfaces and application use-case orchestration (no JPA entities or Kafka/HTTP client types). Outbound ports, port DTO records, and port exceptions live in `application.port.out`; pure-Java application services/routers (such as `CurrencyRoutingPaymentGateway`) live outside `port.out` (e.g., `application.service`).
  - `api`: inbound HTTP adapters (`GET /api/v1/payments/{orderId}`), response DTO `record`s, and error translation.
  - `infrastructure`: Kafka consumer/error-handling config, JSON Schema event validator/deserializer, currency-based payment provider adapters, and PostgreSQL/JPA persistence (`payments`, `processed_events`).
- **Milestone 3 Boundary**: Milestone 3 terminates at idempotent PostgreSQL persistence (`payments` + `processed_events`) and `GET /api/v1/payments/{orderId}`. Do **not** add an outgoing outbox table or publish payment domain events in Milestone 3.
- **Strict Service Isolation**: Zero code imports from `order-service` and zero shared domain modules; `payment-service` connects exclusively to `payments_db` (port `8082`).

## Payment Provider Strategy, Idempotency & Transaction Boundary
- **Strategy + Adapter Selection**: Select the outbound payment provider adapter dynamically by the ISO-4217 `currency` field from the consumed `order.created` (`v1`) event via `PaymentGateway` (`CurrencyRoutingPaymentGateway`) + `PaymentProviderStrategy` beans (`PLN` -> `BLIK`, `EUR`/`USD` -> `STRIPE_CARD`).
- **Simulated Providers**:
  - `SimulatedBlikGatewayAdapter`, `SimulatedStripeCardGatewayAdapter`, and `StatelessSubCentPaymentFaultPolicy` are **deterministic simulations** gated behind `payment.providers.simulated.enabled` (default `true`), intended to be disabled and replaced when real PSP integrations are wired.
  - Deterministic sub-cent rules on `amount.remainder(0.01)`: `0.0053` triggers a transient provider failure (`TransientPaymentProviderException`), `0.0042` triggers a permanent provider decline (`PermanentPaymentProviderException`), and **all other valid `NUMERIC(19, 4)` sub-cent remainders succeed deterministically**. Programmatic test fault overrides belong strictly in `src/test`.
- **Provider Idempotency Key**: `orderId` is the 1:1 business payment key (`payments.order_id UNIQUE`) and canonical source for the external provider `PaymentIdempotencyKey`, whereas `eventId` is the consumed Kafka event deduplication key (`processed_events.event_id PRIMARY KEY`).
- **Transaction Boundary (Critical)**:
  1. Check deduplication (`processed_events` by `eventId` / existing payment for `orderId`) in a short read before invoking any external provider.
  2. Execute external payment provider calls **strictly outside any open database transaction** (never hold a JDBC connection across provider I/O).
  3. Persist the resulting `payments` record and `processed_events` deduplication marker **atomically inside a single short database transaction** (`PaymentRepository.insertWithProcessedEvent`, using plain `@Transactional` (`REQUIRED`) and never invoked inside an already-open transaction), handling concurrent/duplicate redeliveries cleanly via unique constraints (`order_id` on `payments`, `event_id` on `processed_events`).

## Outcome Matrix (`order.created` Processing)

| Outcome / Exception | Retryable? | Consumer & Persistence Action | `GET /api/v1/payments/{orderId}` |
|---|---|---|---|
| `PaymentChargeResult` (provider charge succeeded) | No | Persist `Payment` (`SUCCEEDED`) + `ProcessedEvent` atomically via `insertWithProcessedEvent`; acknowledge offset. | `200 OK` (`status = SUCCEEDED`, `providerReference` present, `failureReason = null`) |
| `PermanentPaymentProviderException` (selected provider business decline, carries `PaymentProvider` + `failureReason`) | No | Persist `Payment` (`FAILED` with `provider` + `failureReason`) + `ProcessedEvent` atomically via `insertWithProcessedEvent`; acknowledge offset. | `200 OK` (`status = FAILED`, `failureReason` present) |
| `TransientPaymentProviderException` (`TransientPaymentException`: timeout / temporary provider unavailability) | **Yes** | Do not write to DB; let exception bubble to Spring Kafka `DefaultErrorHandler` for bounded backoff retries, then publish to `order.events.dlt` if retries exhaust. | `404 Not Found` while unsettled / in DLT |
| `UnsupportedCurrencyException` (`PermanentPaymentException`: valid ISO-4217 currency with no registered strategy) | No | Do **not** create a `payments` row; route **immediately to `order.events.dlt`** (0 retries). | `404 Not Found` (no `payments` row exists) |
| `PaymentDomainValidationException`, deserialization failure, or JSON Schema validation failure | No | Do **not** create a `payments` row; route **immediately to `order.events.dlt`** (0 retries). | `404 Not Found` (no `payments` row exists) |
| `DuplicateProcessedEventException` (same `eventId` already recorded in `processed_events`) | No | Idempotent no-op / skip; acknowledge offset. | Returns existing payment (`200 OK`) if present |
| `DuplicateOrderPaymentException` with a **different `eventId`** (`orderId` already settled by an earlier/concurrent event) | No | Persist **only** `ProcessedEvent` via `ProcessedEventRepository.insert` in a separate short transaction (treating `DuplicateProcessedEventException` as idempotent no-op) and skip/acknowledge so the event cannot loop forever. | Returns existing payment (`200 OK`) |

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
  - Configure Spring Kafka `DefaultErrorHandler` backed by `DeadLetterPublishingRecoverer` with bounded backoff retries for transient failures and immediate DLT routing (non-retryable) for deserialization, schema validation, and non-persisted permanent errors (`UnsupportedCurrencyException`, `PaymentDomainValidationException`).
- **Custom DLT Destination & Partitioning**:
  - Use a custom destination resolver on `DeadLetterPublishingRecoverer` targeting `order.events.dlt` (lowercase `.dlt`, **not** Spring Kafka's default `.DLT` suffix), preserving the original partition/key when possible.
  - Ensure `order.events.dlt` is provisioned with **at least as many partitions** as `order.events`.

## Testing Conventions
- Unit tests (`*Test` / `*Tests`) run via Surefire without Docker (`.\mvnw.cmd test -q`).
- Integration tests (`*IT`) run via Failsafe (`.\mvnw.cmd verify`), MUST carry `@Tag("integration")`, and MUST reuse shared `static` singleton Testcontainers (`PostgreSQL` `postgres:17-alpine` + `Kafka` `apache/kafka:4.3.1`) to avoid repeated container startups and Spring context churn.
