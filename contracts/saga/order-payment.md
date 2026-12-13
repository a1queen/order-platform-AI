# Order <-> Payment Saga Specification

Single source of truth for the asynchronous choreography saga between `order-service` and `payment-service`.

## 1. Choreography Overview

```mermaid
flowchart LR
    OS["order-service (orders_db)"] -- "order.created (v1)" --> OE["order.events"]
    OE --> PS["payment-service (payments_db)"]
    PS -- "deser / contract / unsupported currency / exhausted retries" --> OEDLT["order.events.dlt"]
    PS -- "payment.succeeded / payment.failed (v1)" --> PE["payment.events"]
    PE --> OS
    OS -- "deser / contract / unknown order / mismatch / terminal conflict / exhausted retries" --> PEDLT["payment.events.dlt"]
```

- `order-service` creates an order in status `CREATED` and atomically writes an `order.created` (`v1`) outbox row.
- `payment-service` consumes `order.events`, executes the currency-routed payment provider outside any DB transaction, and atomically persists `processed_events`, `payments` (`SUCCEEDED` or `FAILED`), and a `payment.succeeded` / `payment.failed` (`v1`) outbox row.
- `order-service` consumes `payment.events` and transitions the order from `CREATED` to `PAID` or `PAYMENT_FAILED`.

---

## 2. Transport Contract

### Topics & Provisioning

| Topic | Partitions | Replication Factor (local) | Provisioning Owner & Mechanism | Notes |
|---|---|---|---|---|
| `order.events` | 3 | 1 | `order-service` (`NewTopic` bean via `order.outbox.topic*`) | Partition key = `orderId` |
| `order.events.dlt` | >= 3 (default 3) | 1 | `payment-service` (`NewTopic` bean via `payment.kafka.dlt-topic*`; `AdminClient` in ITs) | Custom lowercase `.dlt` suffix; partitions must be `>= order.events` |
| `payment.events` | 3 | 1 | `payment-service` (`NewTopic` bean via `payment.outbox.topic*`) | Partition key = `orderId` |
| `payment.events.dlt` | >= 3 (default 3) | 1 | `order-service` (`NewTopic` bean via `order.kafka.dlt-topic*`) | Custom lowercase `.dlt` suffix; partitions must be `>= payment.events` |

- `docker-compose.yml` stays unchanged (no init containers); `KafkaAdmin` provisions `NewTopic` beans on service startup.
- **Custom DLT destination resolver**: Both services configure `DeadLetterPublishingRecoverer` with `(record, ex) -> new TopicPartition(dltTopic, partition)` targeting lowercase `.dlt` (never Spring Kafka's default `.DLT`), preserving original partition and key.
- **`allow.auto.create.topics=false`**: `order-service`'s Kafka consumer explicitly sets `spring.kafka.consumer.properties[allow.auto.create.topics]=false` so it never auto-creates `payment.events` with 1 partition. `order-service` Kafka integration tests MUST explicitly pre-create `payment.events` with 3 partitions via `AdminClient`.

### Record Key, Headers & Identity

- **Record key**: Canonical 36-character UUID string of `orderId`, UTF-8 encoded.
- **Required Kafka headers** (strict UTF-8 decoded with `CodingErrorAction.REPORT`, non-blank, trimmed):
  - `event-id`: Canonical UUID string matching `envelope.eventId`.
  - `event-type`: Event type string matching `envelope.eventType` (`order.created`, `payment.succeeded`, or `payment.failed`).
  - `schema-version`: Integer string matching `envelope.schemaVersion` (`"1"`).
- **Duplicate header policy**:
  - Producers MUST emit each required header (`event-id`, `event-type`, `schema-version`) **strictly once** per record.
  - `order-service`'s `payment.events` consumer rejects records where any required header appears more than once (`headers.headers(name)` count `!= 1`) with non-retryable `InboundEventContractException` (routed to `payment.events.dlt`).
  - *Cross-service note*: `payment-service`'s Milestone 3 `OrderCreatedEventV1ContractValidator` currently reads `headers.lastHeader(name)`; tightening it to reject duplicate headers is tracked in Section 7 (Backlog).
- **Cross-field invariants** (enforced by consumers after schema validation):
  - `Kafka record key == envelope.aggregateId == payload.orderId` (logical UUID equality after canonical 36-character format check).
  - `event-id` header `== envelope.eventId`.
  - `event-type` header `== envelope.eventType`.
  - `schema-version` header `== envelope.schemaVersion`.
- **Correlation & Aggregate Identity**:
  - `envelope.aggregateId` is the **saga correlation id (`orderId`)** — identical across `order.events` and `payment.events` because payment settlement is strictly `1:1` per `orderId` (`payments.order_id UNIQUE`).
  - `payload.paymentId` carries the **payment aggregate id (`payments.id`)**.
  - In `payment-service`'s `outbox_events` table, `aggregate_type = "Payment"` and `aggregate_id = payment.orderId()`. `payment-service` owns the `Payment` aggregate (hence `aggregate_type = "Payment"`), while storing `orderId` in `aggregate_id` directly drives both the Kafka partition key (`orderId`) and per-aggregate outbox head-of-line deferral (`OutboxPoller`), guaranteeing per-order partition ordering across the saga.
- **`eventId`**: Generated as the outbox row primary key (`outbox_events.id`, `UUID.randomUUID()`) inside the settlement transaction; remains identical across all outbox publisher retries for downstream idempotency.
- **`occurredAt`**: Derived from `payment.createdAt()` (equal to `payment.updatedAt()` at settlement), truncated to `ChronoUnit.MICROS` UTC and serialized with `DateTimeFormatterBuilder().appendInstant(6)` (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).

---

## 3. Event Schemas & Golden Examples

All event schemas use **JSON Schema Draft 2020-12** with `"additionalProperties": false` on both envelope and payload (strict-schema evolution: any new field requires `v2`):

- [order-created.v1.schema.json](../events/order-created.v1.schema.json) (`eventType: "order.created"`, `schemaVersion: 1`)
- [payment-succeeded.v1.schema.json](../events/payment-succeeded.v1.schema.json) (`eventType: "payment.succeeded"`, `schemaVersion: 1`)
- [payment-failed.v1.schema.json](../events/payment-failed.v1.schema.json) (`eventType: "payment.failed"`, `schemaVersion: 1`)

### Payment Event Payload Fields (`v1`)

| Field | `payment.succeeded` (`v1`) | `payment.failed` (`v1`) | Constraints & Source (`payments` table / `Payment` domain) |
|---|---|---|---|
| `paymentId` | Required (`uuid`) | Required (`uuid`) | `payments.id` |
| `orderId` | Required (`uuid`) | Required (`uuid`) | `payments.order_id` (`== aggregateId == record key`) |
| `amount` | Required (`string`) | Required (`string`) | Positive scale-4 string `^(0\|[1-9]\d{0,14})\.\d{4}$`, `!= "0.0000"` (`NUMERIC(19, 4)`) |
| `currency` | Required (`string`) | Required (`string`) | `^[A-Z]{3}$` + valid ISO-4217 (`Currency.getInstance` in Java) |
| `provider` | Required (`string`) | Required (`string`) | `^[A-Z][A-Z0-9_]{0,31}$` (`payments.provider NOT NULL`) |
| `providerReference` | Required (`string`) | Optional / nullable (`["string", "null"]`) | `1..128` chars, `^\S([\s\S]*\S)?$` (trimmed, non-blank; matches `Payment` & `btrim`). Producer serializes `"providerReference": null` when absent; schema accepts both `null` and omitted. |
| `failureReason` | **Disallowed** | Required (`string`) | `1..512` chars, `^\S([\s\S]*\S)?$` (trimmed, non-blank; matches `Payment` & `btrim`). |
| `status` | Required (`const: "SUCCEEDED"`) | Required (`const: "FAILED"`) | Terminal settlement status |

### Consumer Validation & Golden Fixtures

- **Offline single-parse validation**: Consumers parse JSON once into Jackson 3 `JsonNode` (`USE_BIG_DECIMAL_FOR_FLOATS`, `FAIL_ON_TRAILING_TOKENS`), validate against the classpath schema (`/contracts/events/*.schema.json`) using `com.networknt:json-schema-validator:3.0.9` (`SpecificationVersion.DRAFT_2020_12`, `formatAssertionsEnabled=false`, `fetchRemoteResources=false`), and enforce explicit Java checks (canonical UUIDs, strict 6-digit microsecond UTC `Instant`, 32-bit `isInt()`, positive scale-4 `BigDecimal`, ISO-4217 `Currency.getInstance`, trimmed non-blank bounds, and cross-field equality).
- **Shared golden fixtures** under `contracts/events/examples/`:
  - Naming convention: `<event-kebab>.v<N>.valid*.json` MUST pass schema validation (and carry `aggregateId == payload.orderId` + valid ISO-4217 currencies for end-to-end validator tests); `<event-kebab>.v<N>.invalid*.json` MUST fail schema validation under both `formatAssertionsEnabled=false` and `formatAssertionsEnabled=true`.
  - **Parameterized contract tests**: Contract unit tests in **both** `payment-service` and `order-service` discover and parameterize over `contracts/events/examples/` dynamically by filename pattern (never hard-coded fixture lists).
  - **Production JAR isolation**: Both services' Maven `<resources>` include only `*.schema.json` (non-recursively) from `../../contracts/events` into `contracts/events`. Golden examples are exposed solely to tests via `<testResources>` (retaining `src/test/resources`) and are never packaged into production JARs.

---

## 4. Order State Machine & Consumer (`order-service`)

- **`OrderStatus`**: `CREATED` -> `PAID` | `PAYMENT_FAILED`.
- **`OrderResponse`**: Expands only visible `status` values (`CREATED`, `PAID`, `PAYMENT_FAILED`). Does **not** add `paymentId`, `failureReason`, or `updatedAt` (payment details stay owned by `payment-service` on `GET /api/v1/payments/{orderId}`).
- **Staged header-first dispatch** (before JSON parsing or DB access):
  - Present, trimmed, single unknown `event-type` header -> log `DEBUG`, **skip & acknowledge** without DB writes.
  - Missing, blank, untrimmed, invalid UTF-8, or duplicate required header, unsupported `schema-version`, malformed JSON, schema violation, or cross-field mismatch -> non-retryable `InboundEventContractException` / `DeserializationException` -> **0 retries -> `payment.events.dlt`** (no DB writes).

### State-Machine Matrix

| Current Order Status | Incoming Validated Event | Condition | DB Action | Kafka / DLT Action |
|---|---|---|---|---|
| Any | Any (`payment.succeeded` / `payment.failed`) | `eventId` already in `processed_events` | No-op (`ON CONFLICT (event_id) DO NOTHING` -> `0` rows) | **Skip & ack** |
| Not found (unknown `orderId`) | Any | No matching row in `orders` | Rollback (do **not** write `processed_events`) | **DLT** (`OrderNotFoundForPaymentEventException`, 0 retries) |
| Any | Any | `event.amount.compareTo(order.totalAmount) != 0` or `!event.currency.equals(order.currency)` | Rollback (do **not** mutate `orders` or write `processed_events`) | **DLT** (`OrderPaymentMismatchException`, 0 retries) |
| `CREATED` | `payment.succeeded` | Amount & currency match | Atomic tx: insert `processed_events` + conditional `UPDATE orders SET status = 'PAID', updated_at = GREATEST(created_at, :now) WHERE id = :id AND status = 'CREATED'` | **Commit & ack** |
| `CREATED` | `payment.failed` | Amount & currency match | Atomic tx: insert `processed_events` + conditional `UPDATE orders SET status = 'PAYMENT_FAILED', updated_at = GREATEST(created_at, :now) WHERE id = :id AND status = 'CREATED'` | **Commit & ack** |
| `PAID` | `payment.succeeded` | New `eventId`, amount & currency match | Commit `processed_events` only (no `orders` update); log `WARN` | **Skip & ack** (idempotent same-outcome duplicate) |
| `PAYMENT_FAILED` | `payment.failed` | New `eventId`, amount & currency match | Commit `processed_events` only (no `orders` update); log `WARN` | **Skip & ack** (idempotent same-outcome duplicate) |
| `PAID` | `payment.failed` | New `eventId`, conflicting terminal outcome | Rollback (do **not** mutate `orders` or write `processed_events`) | **DLT** (`InvalidOrderStateTransitionException`, 0 retries) |
| `PAYMENT_FAILED` | `payment.succeeded` | New `eventId`, conflicting terminal outcome | Rollback (do **not** mutate `orders` or write `processed_events`) | **DLT** (`InvalidOrderStateTransitionException`, 0 retries) |
| Any | Any | Unexpected DB constraint violation (`DataIntegrityViolationException`) | Rollback | **DLT** (non-retryable, 0 retries) |
| Any | Any | Transient DB error (e.g. `TransientDataAccessException`, timeout) | Rollback | **Retry** (`DefaultErrorHandler`, `max-retries=2`, `1s -> 2s`), then **DLT** if exhausted |

### DB Concurrency & Schema (`order-service` `V4`)

- **No `CHECK` drop required**: `order-service` `V2` defines `orders.status VARCHAR(32) NOT NULL` without a rigid `CHECK (status IN (...))` constraint.
- **Migration `V4__add_orders_updated_at_and_processed_events.sql`**:
  - Add `orders.updated_at TIMESTAMPTZ NOT NULL` (backfilled from `created_at`), `CONSTRAINT ck_orders_updated_at_not_before_created_at CHECK (updated_at >= created_at)`, and optional non-rigid `CONSTRAINT ck_orders_status_format CHECK (status ~ '^[A-Z][A-Z0-9_]{0,31}$')`. `OrderJpaEntity` initializes `updated_at = created_at` on creation.
  - Create `processed_events (event_id UUID PK, order_id UUID NOT NULL, event_type VARCHAR(128) NOT NULL CHECK (length(btrim(event_type)) > 0), processed_at TIMESTAMPTZ NOT NULL)` matching `payment-service` `V2`.
- **Transaction & Hexagonal Boundary**:
  - `@Transactional` lives strictly in `infrastructure.persistence` (ArchUnit forbids Spring annotations in `application`).
  - Use a pure `JdbcClient` settlement adapter (avoiding mixing a JPA-managed `OrderJpaEntity` with raw JDBC `UPDATE` in the same persistence context):
    1. `INSERT INTO processed_events (...) ON CONFLICT (event_id) DO NOTHING`. If `0` rows inserted, return duplicate-skip immediately without aborting the PostgreSQL transaction (`25P02`) or triggering Spring `rollbackOnly`.
    2. Lock the order row: `SELECT id, currency, total_amount, status FROM orders WHERE id = :id FOR UPDATE`.
    3. Delegate transition & monetary equality (`compareTo`) validation to pure `domain`/`application` logic.
    4. Execute conditional `UPDATE orders SET status = :target, updated_at = GREATEST(created_at, :now) WHERE id = :id AND status = 'CREATED'` (assert `1` row updated; `GREATEST` prevents clock-skew `CHECK` violations).
    5. Any DLT-bound exception rolls back the transaction so `processed_events` stays clean for operator DLT replay.

### Consumer & DLT Configuration (`order-service`)

- `spring.kafka.consumer.group-id=order-service`, `@KafkaListener(id = "orderPaymentEventsListener", idIsGroup = false, ...)`, `spring.kafka.listener.ack-mode=record`, `spring.kafka.consumer.enable-auto-commit=false`, `spring.kafka.consumer.auto-offset-reset=earliest`, `spring.kafka.consumer.properties[allow.auto.create.topics]=false`, `spring.kafka.consumer.max-poll-records=10`, `spring.kafka.consumer.properties[max.poll.interval.ms]=300000`.
- `ErrorHandlingDeserializer` wrapping `StrictUtf8StringDeserializer` for both key and value.
- `DefaultKafkaProducerFactoryCustomizer` wiring `DelegatingByTypeSerializer` (`String` + `byte[]`) so `DeadLetterPublishingRecoverer` can serialize `DeserializationException` raw `byte[]` payloads to `payment.events.dlt` while keeping `KafkaOutboxEventSender` working identically (remove redundant `spring.kafka.producer.key-serializer`/`value-serializer` properties once customizer is wired).
- `DefaultErrorHandler`: `setCommitRecovered(true)`, bounded exponential backoff (`max-retries=2`, `1s -> 2s`), non-retryable exceptions: `InboundEventContractException`, `DeserializationException`, `OrderNotFoundForPaymentEventException`, `OrderPaymentMismatchException`, `InvalidOrderStateTransitionException`, `DataIntegrityViolationException`.
- Graceful shutdown: `server.shutdown=graceful`, `spring.lifecycle.timeout-per-shutdown-phase=30s`, `order.kafka.shutdown-timeout=25s`.

---

## 5. Payment Service Outbox Boundary (`payment-service`)

### Transaction Boundary

1. **Fast-path deduplication reads** (outside write tx): `processedEventRepository.existsByEventId(eventId)` and `paymentRepository.existsByOrderId(orderId)`.
   - If `orderId` is already settled (different `eventId`), persist **only** `processed_events` in a short tx and acknowledge — **never** write an `outbox_events` row.
2. **External payment provider call**: Execute `paymentGateway.charge(chargeCommand)` **strictly outside any open DB transaction**.
3. **Atomic settlement write** (single short `@Transactional` tx): Persist all three rows atomically in strict flush order:
   1. `processed_events` (flush 1st — exact redeliveries raise `DuplicateProcessedEventException` deterministically),
   2. `payments` (`SUCCEEDED` or `FAILED`, flush 2nd — concurrent order races raise `DuplicateOrderPaymentException`),
   3. `outbox_events` (`PENDING`, `aggregate_type = 'Payment'`, `aggregate_id = payment.orderId()`, `event_type = 'payment.succeeded'` or `'payment.failed'`, `schema_version = 1`, flush 3rd).
4. **Race recovery**:
   - `DuplicateProcessedEventException`: transaction rolls back (0 outbox rows) -> skip & ack.
   - `DuplicateOrderPaymentException`: transaction rolls back (speculative outbox row rolled back) -> separate short tx inserts **only** `processed_events` -> skip & ack (**never** writes an outbox row).

### Outbox Schema & Publisher Parity

- **Migration `V3__create_outbox_events_table.sql`** in `payment-service`: exact schema parity with `order-service` `V3__create_outbox_events_table.sql` (`PENDING`/`PUBLISHED`/`FAILED`, `retry_count`, `next_attempt_at`, `created_at`, `published_at`, `last_error VARCHAR(1024)`, and partial index `idx_outbox_events_pending_poll ON outbox_events (next_attempt_at, created_at, id) WHERE status = 'PENDING'`).
- **Properties (`payment.outbox.*`)**: Exact parity with `order.outbox.*`:
  - `topic=payment.events`, `topic-partitions=3`, `topic-replicas=1`, `scheduling-enabled=true`, `poll-interval=1000ms`, `batch-size=20`, `max-retries=5`, `send-timeout=5s`, `max-block-timeout=3s`, `backoff.initial-delay=1s`, `backoff.multiplier=2.0`, `backoff.max-delay=60s`.
- **Reference classes in `order-service`**: Mirror `OutboxConfiguration`, `OutboxProperties`, `OutboxPoller`, `OutboxPollerScheduler`, `OutboxRetryPolicy`, `KafkaOutboxEventSender`, `OutboxEventJsonSerializer`, `OutboxStore`, `ClaimedOutboxEvent`, `OutboxMessage`, `OutboxEventSender`, `OutboxPublishException`, `PostgresOutboxStore` (`FOR UPDATE SKIP LOCKED`, `REQUIRES_NEW`, lease fencing on `next_attempt_at = :claimedUntil`), `OutboxEventJpaEntity`, `OutboxStatus`, and `SpringDataOutboxEventRepository`.
- **Producer reuse**: `payment-service` already configures `DefaultKafkaProducerFactoryCustomizer` with `DelegatingByTypeSerializer` (`String` + `byte[]`) and `KafkaTemplate<Object, Object>` for DLT; `KafkaOutboxEventSender` injects `KafkaTemplate<Object, Object>` (sending `String` key/value) and adds `spring.kafka.producer.properties[linger.ms]=5` for parity.

---

## 6. End-to-End Failure Matrix & `CREATED` Liveness Gap

### Unified Saga Failure Matrix

| Stage | Fault Class | Persistence Effect | Resulting Topic / Status |
|---|---|---|---|
| `order-service` -> `order.events` | Kafka broker unavailable | Outbox row stays `PENDING` with exponential backoff, then `FAILED` after `max-retries` | Retried by `OutboxPoller`; order remains `CREATED` until published |
| `payment-service` <- `order.events` | Permanent provider decline (`PermanentPaymentProviderException`) | `processed_events` + `payments(FAILED)` + `outbox_events(payment.failed)` | `payment.events` -> `order-service` sets `PAYMENT_FAILED` |
| `payment-service` <- `order.events` | Transient provider error (`TransientPaymentProviderException`) | None while retrying; none if exhausted | Retried (`2` retries, `1s -> 2s`) -> `order.events.dlt`; order remains `CREATED` |
| `payment-service` <- `order.events` | `UnsupportedCurrencyException` | **No `payments` row**, no `processed_events`, no outbox row | **0 retries -> `order.events.dlt`**; `GET /api/v1/payments/{orderId}` = `404`; order remains `CREATED` |
| `payment-service` <- `order.events` | Deserialization / contract / domain validation error | **No `payments` row**, no `processed_events`, no outbox row | **0 retries -> `order.events.dlt`**; order remains `CREATED` |
| `payment-service` -> `payment.events` | Kafka broker unavailable | Outbox row stays `PENDING` with backoff, then `FAILED` | Retried by `OutboxPoller`; order remains `CREATED` until published |
| `order-service` <- `payment.events` | Deserialization / contract / unknown order / mismatch / terminal conflict / constraint error | Transaction rolled back (no `orders` mutation, no `processed_events`) | **0 retries -> `payment.events.dlt`** |
| `order-service` <- `payment.events` | Transient DB error | Transaction rolled back | Retried (`2` retries, `1s -> 2s`) -> `payment.events.dlt` |

### `CREATED` Liveness Gap (Documented Design Trade-Off)

- **Behavior**: `UnsupportedCurrencyException` and inbound contract/deserialization failures (as well as exhausted transient provider retries) route to `order.events.dlt` without creating a `payments` row (`GET /api/v1/payments/{orderId}` returns `404`) and without emitting `payment.failed`. Consequently, **the corresponding order remains in `CREATED` indefinitely**, with the only diagnostic trace living in `order.events.dlt`.
- **Rationale**: Retains the Milestone 3 decision and `V2` schema integrity (`payments.provider NOT NULL` with `^[A-Z][A-Z0-9_]{0,31}$`) without introducing synthetic sentinel providers or making `payload.provider` nullable. Unsupported currencies can represent an unconfigured provider deployment; routing to `order.events.dlt` preserves replayability once support is enabled rather than irreversibly failing the order.
- **Operational recovery**: Alert on `order.events.dlt` consumer lag/depth; fix the root cause (e.g., enable currency strategy or repair payload) and replay the DLT record to `order.events`.

---

## 7. Cross-Service E2E Verification & Backlog

### Re-Runnable E2E Smoke Verification

The final integration step commits a **re-runnable E2E smoke script** (run against `docker compose up -d` with both `order-service` and `payment-service` running with `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true`, after verifying `order.events`, `order.events.dlt`, `payment.events`, and `payment.events.dlt` exist with `>= 3` partitions) asserting all three core saga outcomes:
1. **Happy path (`PAID`)**: Create an order in `PLN` or `EUR` (normal amount) -> `GET /api/v1/payments/{orderId}` returns `200 OK` (`SUCCEEDED`) -> `GET /api/v1/orders/{orderId}` transitions to `PAID`.
2. **Permanent decline (`PAYMENT_FAILED`)**: Create an order with `.0042` sub-cent amount -> `GET /api/v1/payments/{orderId}` returns `200 OK` (`FAILED` with `failureReason`) -> `GET /api/v1/orders/{orderId}` transitions to `PAYMENT_FAILED`.
3. **Unsupported currency liveness gap (`CREATED` + `order.events.dlt`)**: Create an order in an unsupported ISO-4217 currency (e.g., `GBP`) -> record appears in `order.events.dlt` -> `GET /api/v1/payments/{orderId}` returns `404 Not Found` -> `GET /api/v1/orders/{orderId}` remains `CREATED`.

### Backlog

1. **`CREATED` liveness gap remediation**: Add a scheduled `CREATED` order expiry/timeout sweep (e.g., `CREATED -> CANCELLED`/`EXPIRED` after SLA) and/or explicit supported-currency allow-list validation in `order-service`.
2. **`processed_events` retention**: Define and implement a bounded retention / pruning policy for `processed_events` in both `order-service` and `payment-service` to prevent unbounded table growth.
3. **Header-duplication parity in `payment-service`**: Tighten `OrderCreatedEventV1ContractValidator` on `order.events` to reject duplicate required headers (`count != 1`) rather than reading `lastHeader`, matching `order-service`'s `payment.events` validator.
