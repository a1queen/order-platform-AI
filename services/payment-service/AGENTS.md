# Payment Service — Context & Architecture

## Scope & Hexagonal Architecture
- Base package: `com.orderplatform.payment_service` organized into strict hexagonal layers (enforced by ArchUnit starting in Step 0b):
  - `domain`: pure Java domain model, value objects, domain exceptions, and domain invariants (zero Spring, JPA, Kafka, or Jackson imports).
  - `application`: inbound/outbound port interfaces and application use-case orchestration (no JPA entities or Kafka/HTTP client types). Outbound ports, port DTO records, and port exceptions live in `application.port.out`; pure-Java application services/routers (such as `CurrencyRoutingPaymentGateway`) live outside `port.out` (e.g., `application.service`).
  - `api`: inbound HTTP adapters (`GET /api/v1/payments/{orderId}`), response DTO `record`s, and error translation.
  - `infrastructure`: Kafka consumer/error-handling config, JSON Schema event validator/deserializer, currency-based payment provider adapters, outbound transactional outbox (`outbox_events` -> `payment.events`), and PostgreSQL/JPA persistence (`payments`, `processed_events`, `outbox_events`).
- **Milestone 3 -> Milestone 4 Scope**: Milestone 3 established idempotent PostgreSQL persistence (`payments` + `processed_events`), `order.events.dlt` handling, and `GET /api/v1/payments/{orderId}`. Milestone 4 extends settlement with a transactional outbox publishing `payment.succeeded` / `payment.failed` (`v1`) to `payment.events` per [`../../contracts/saga/order-payment.md`](../../contracts/saga/order-payment.md).
- **Strict Service Isolation**: Zero code imports from `order-service` and zero shared domain modules; `payment-service` connects exclusively to `payments_db` (port `8082`).

## Milestone 4 Outbox (Service-Local Notes)
- Full saga contract (topics, headers, schemas, atomic `processed_events` + `payments` + `outbox_events` boundary, duplicate-race rules, failure matrix, and retained M3 `UnsupportedCurrencyException` DLT behavior) lives in [`../../contracts/saga/order-payment.md`](../../contracts/saga/order-payment.md).
- **Database Migration**: `V1`–`V2` are immutable; add `V3__create_outbox_events_table.sql` mirroring `order-service` `V3` (`PENDING`/`PUBLISHED`/`FAILED`, partial index `idx_outbox_events_pending_poll`).
- **Properties & Producer Reuse**: Configure `payment.outbox.*` (matching `order.outbox.*`, default `topic=payment.events`, `topic-partitions=3`, `topic-replicas=1`; set `payment.outbox.scheduling-enabled=false` in `src/test/resources/config/application.properties`). Provision `payment.events` (3 partitions, RF 1) and `order.events.dlt` (3 partitions, RF 1, via `payment.kafka.dlt-topic*`) as `NewTopic` beans so local `docker compose` never auto-creates a 1-partition DLT. Reuse the existing `KafkaTemplate<Object, Object>` (with `DelegatingByTypeSerializer`) in `KafkaOutboxEventSender` and add `spring.kafka.producer.properties[linger.ms]=5`.
- **Golden Fixtures**: Expose `../../contracts/events/examples/*.json` via Maven `<testResources>` (retaining `src/test/resources`, never packaged into production JARs) and parameterize contract unit tests dynamically over `contracts/events/examples/`.

## Payment Provider Strategy, Idempotency & Transaction Boundary
- **Strategy + Adapter Selection**: Select the outbound payment provider adapter dynamically by the ISO-4217 `currency` field from the consumed `order.created` (`v1`) event via `PaymentGateway` (`CurrencyRoutingPaymentGateway`) + `PaymentProviderStrategy` beans (`PLN` -> `BLIK`, `EUR`/`USD` -> `STRIPE_CARD`).
- **Simulated Providers**:
  - `SimulatedBlikGatewayAdapter`, `SimulatedStripeCardGatewayAdapter`, and `StatelessSubCentPaymentFaultPolicy` are **deterministic simulations** gated behind `payment.providers.simulated.enabled` (fail-closed default `false`, `matchIfMissing = false`), intended to be replaced when real PSP integrations are wired. Local manual runs require setting `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true` (integration tests enable it via `src/test/resources/config/application.properties`).
  - Deterministic sub-cent rules on `amount.remainder(0.01)`: `0.0053` triggers a transient provider failure (`TransientPaymentProviderException`), `0.0042` triggers a permanent provider decline (`PermanentPaymentProviderException`), and **all other valid `NUMERIC(19, 4)` sub-cent remainders succeed deterministically**. Programmatic test fault overrides belong strictly in `src/test`.
  - **Future Real PSP Adapters**: Must sanitize and truncate any external error message to `<= 512` characters (trimmed, no PII/secrets) before throwing `PermanentPaymentProviderException` (`payments.failure_reason VARCHAR(512)`).
- **Provider Idempotency Key**: `orderId` is the 1:1 business payment key (`payments.order_id UNIQUE`) and canonical source for the external provider `PaymentIdempotencyKey`, whereas `eventId` is the consumed Kafka event deduplication key (`processed_events.event_id PRIMARY KEY`).
- **Transaction Boundary (Critical)**:
  1. Check deduplication (`processed_events` by `eventId` / existing payment for `orderId`) in a short read before invoking any external provider.
  2. Execute external payment provider calls **strictly outside any open database transaction** (never hold a JDBC connection across provider I/O).
  3. Persist the resulting `processed_events` deduplication marker, `payments` record, and `outbox_events` row **atomically inside a single short database transaction** (plain `@Transactional` (`REQUIRED`), never invoked inside an already-open transaction; flush `processed_events` first, then `payments`, then `outbox_events`), handling concurrent/duplicate redeliveries cleanly via unique constraints (`event_id` on `processed_events`, `order_id` on `payments`). Duplicate-order races roll back the speculative outbox row and record only `processed_events` in a separate short transaction.

## Outcome Matrix (`order.created` Processing)

| Outcome / Exception | Retryable? | Consumer & Persistence Action | `GET /api/v1/payments/{orderId}` |
|---|---|---|---|
| `PaymentChargeResult` (provider charge succeeded) | No | Persist `ProcessedEvent` + `Payment` (`SUCCEEDED`) + `payment.succeeded` outbox row atomically; acknowledge offset. | `200 OK` (`status = SUCCEEDED`, `providerReference` present, `failureReason = null`) |
| `PermanentPaymentProviderException` (selected provider business decline, carries `PaymentProvider` + `failureReason`) | No | Persist `ProcessedEvent` + `Payment` (`FAILED` with `provider` + `failureReason`) + `payment.failed` outbox row atomically; acknowledge offset. | `200 OK` (`status = FAILED`, `failureReason` present) |
| `TransientPaymentProviderException` (`TransientPaymentException`: timeout / temporary provider unavailability) | **Yes** | Do not write to DB; let exception bubble to Spring Kafka `DefaultErrorHandler` for bounded backoff retries, then publish to `order.events.dlt` if retries exhaust. | `404 Not Found` while unsettled / in DLT |
| `UnsupportedCurrencyException` (`PermanentPaymentException`: valid ISO-4217 currency with no registered strategy) | No | Do **not** create a `payments` row; route **immediately to `order.events.dlt`** (0 retries). | `404 Not Found` (no `payments` row exists) |
| `PaymentDomainValidationException`, deserialization failure, or JSON Schema validation failure | No | Do **not** create a `payments` row; route **immediately to `order.events.dlt`** (0 retries). | `404 Not Found` (no `payments` row exists) |
| `DuplicateProcessedEventException` (same `eventId` already recorded in `processed_events`) | No | Idempotent no-op / skip; acknowledge offset. | Returns existing payment (`200 OK`) if present |
| `DuplicateOrderPaymentException` with a **different `eventId`** (`orderId` already settled by an earlier/concurrent event) | No | Persist **only** `ProcessedEvent` via `ProcessedEventRepository.insert` in a separate short transaction (treating `DuplicateProcessedEventException` as idempotent no-op) and skip/acknowledge so the event cannot loop forever. | Returns existing payment (`200 OK`) |

## Kafka Consumer & Event Contract Validation
- **Topic & Consumer Settings**:
  - Source topic: `order.events` (partition key = `orderId` / `aggregateId`).
  - Consumer configuration: `spring.kafka.consumer.group-id=payment-service` paired with `@KafkaListener(id = "paymentOrderEventsListener", idIsGroup = false, groupId = "${spring.kafka.consumer.group-id}", topics = "${payment.kafka.order-events-topic:order.events}", concurrency = "${spring.kafka.listener.concurrency:1}")`, `spring.kafka.listener.ack-mode=record` (`AckMode.RECORD`), `spring.kafka.listener.concurrency=${PAYMENT_KAFKA_CONCURRENCY:1}`, `spring.kafka.consumer.enable-auto-commit=false`, `spring.kafka.consumer.auto-offset-reset=earliest`, `spring.kafka.consumer.max-poll-records=10`, `spring.kafka.consumer.properties[max.poll.interval.ms]=300000`, and `ErrorHandlingDeserializer` wrapping `StrictUtf8StringDeserializer` delegates for key and value.
  - **Graceful Shutdown & Probes**: `server.shutdown=graceful`, `spring.lifecycle.timeout-per-shutdown-phase=30s`, `payment.kafka.shutdown-timeout=25s` (wired to `ContainerProperties.setShutdownTimeout` via `ContainerCustomizer`, exceeding the `21s` single-record retry+DLT budget), `spring.datasource.hikari.connection-timeout=5000`, and `management.endpoint.health.probes.enabled=true`.
  - **`max.poll.interval.ms` & Timeout Design Budget**: Simulated provider adapters execute in memory without enforcing network timeouts. Future real HTTP PSP adapters must enforce bounded socket timeouts (`connectTimeout <= 2s`, `readTimeout <= 3s` = `5s` max per attempt) so even a worst-case 10-record fault batch (`10 * (3 attempts * 5s + 3s backoff + <= 3s DLT publish) = 210s`) stays strictly below `max.poll.interval.ms = 300000` (`300s`) without triggering consumer-group eviction.
- **Header Dispatch & Contract Validation**:
  - Staged header dispatch before JSON Schema validation: inspect `event-type` first (`order.events` may carry multiple event types). A present unknown `event-type` is logged at `DEBUG` and skipped/acknowledged cleanly; missing, blank, or untrimmed `event-type`, or known `order.created` with missing or unsupported `schema-version` (`!= 1`), raises non-retryable `InboundEventContractException` (`infrastructure.kafka`, routed to `order.events.dlt`).
  - Single-source classpath schema `/contracts/events/order-created.v1.schema.json` packaged from `../../contracts/events` via Maven `<resources>` (explicitly retaining `src/main/resources`; Docker builds for `payment-service` must use the **repository root** as the Docker build context).
  - Offline single-parse validation (`com.networknt:json-schema-validator:3.0.9`, Draft 2020-12, `formatAssertionsEnabled=false`, `fetchRemoteResources=false`): parse JSON once into Jackson 3 `JsonNode` with `USE_BIG_DECIMAL_FOR_FLOATS`, validate `JsonNode` against the schema, explicitly validate canonical UUIDs, strict 6-digit microsecond UTC `Instant`, 32-bit `isInt()`, and scale-4 positive `BigDecimal` in Java, and enforce cross-field consistency (`key == aggregateId == payload.orderId`, `event-id` header `== eventId`, `event-type` header `== eventType`, `schema-version` header `== schemaVersion`).
  - **Strict-Schema Evolution Trade-Off**: `order-created.v1.schema.json` sets `"additionalProperties": false` on both envelope and `payload`/items, so **any** field added by `order-service` breaks `v1` validation and requires introducing a `v2` schema (`schemaVersion: 2`).

## Retry & Dead-Letter Topic (DLT) Handling
- **Blocking Retry Pipeline**:
  - Configure `ErrorHandlingDeserializer` wrapping key/value deserializers so malformed bytes/JSON reach the container error handler rather than causing poison-pill poll loops.
  - Configure Spring Kafka `DefaultErrorHandler` backed by `DeadLetterPublishingRecoverer` with bounded backoff retries for transient failures and immediate DLT routing (non-retryable) for deserialization, schema validation, and non-persisted permanent errors (`UnsupportedCurrencyException`, `PaymentDomainValidationException`).
- **Custom DLT Destination & Partitioning**:
  - Use a custom destination resolver on `DeadLetterPublishingRecoverer` targeting `order.events.dlt` (lowercase `.dlt`, **not** Spring Kafka's default `.DLT` suffix), preserving the original partition/key when possible.
  - Ensure `order.events.dlt` is provisioned with **at least as many partitions** as `order.events`.

## REST Read API (`GET /api/v1/payments/{orderId}`)
- Hexagonal read path: `PaymentController` (`api`) -> `GetPaymentByOrderIdUseCase` (`application.port.in`) -> `GetPaymentByOrderIdService` (`application.service`) -> `PaymentRepository.findByOrderId` (`@Transactional(readOnly = true)`).
- Responses match `order-service` conventions:
  - `200 OK` (`application/json`) returning `PaymentResponse` (`amount` formatted as a scale-4 `String`, `providerReference` populated for `SUCCEEDED`, `failureReason` populated for `FAILED`).
  - `404 Not Found` (`application/problem+json`, `urn:order-platform:problem:payment-not-found`) when no settled payment exists for `orderId`.
  - `400 Bad Request` (`application/problem+json`, `urn:order-platform:problem:validation-error`, `errors: [{ field: "orderId", message: "invalid value format" }]`) for malformed UUID path variables.

## Testing Conventions
<!-- [DISABLED / ARCHIVED — DO NOT FOLLOW]
## Testing & Milestone Audit Conventions
-->
- Unit tests (`*Test` / `*Tests`) run via Surefire without Docker (`.\mvnw.cmd test`).
- Integration tests (`*IT`) run via Failsafe (`.\mvnw.cmd verify`), MUST carry `@Tag("integration")`, and MUST reuse shared `static` singleton Testcontainers (`PostgreSQL` `postgres:17-alpine` + `Kafka` `apache/kafka:4.3.1`) to avoid repeated container startups and Spring context churn.