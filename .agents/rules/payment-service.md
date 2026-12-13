---
trigger: glob
globs: "services/payment-service/**"
---

# Payment Service Context Rule

When inspecting, planning, or modifying files under `services/payment-service/**`, read and follow `services/payment-service/AGENTS.md` and `contracts/saga/order-payment.md`:

- **Hexagonal layers** under `com.orderplatform.payment_service` (`domain`, `application`, `api`, `infrastructure`); persists `payments`, `processed_events`, and `outbox_events` (`V3+`) in `payments_db`, publishes `payment.succeeded` / `payment.failed` (`v1`) to `payment.events`, and serves `GET /api/v1/payments/{orderId}`.
- **Provider Strategy + Transaction Boundary**: select payment provider adapter by `currency` from `order-created.v1`, pass `orderId` as provider idempotency key, execute provider calls **strictly outside any DB transaction**, then persist `processed_events`, `payments`, and `outbox_events` atomically (duplicate-order races write only `processed_events`, never an outbox row).
- **Kafka Consumer, Outbox & DLT**: validate inbound events against `../../contracts/events/order-created.v1.schema.json`, use explicit `AckMode` and `auto-offset-reset=earliest`, zero imports from `order-service`, route non-persisted failures (`UnsupportedCurrencyException`, contract/deserialization errors, exhausted retries) via `ErrorHandlingDeserializer` + `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` to custom `order.events.dlt` (`>= order.events` partitions), and publish outbound events via `FOR UPDATE SKIP LOCKED` lease-fenced outbox poller (`payment.outbox.*`).
- **Integration Tests**: `*IT` classes must use `@Tag("integration")` and shared `static` Testcontainers (`PostgreSQL` + `Kafka`).
