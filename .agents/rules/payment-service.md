---
trigger: glob
globs: "services/payment-service/**"
---

# Payment Service Context Rule

When inspecting, planning, or modifying files under `services/payment-service/**`, read and follow `services/payment-service/AGENTS.md`:

- **Hexagonal layers** under `com.orderplatform.payment_service` (`domain`, `application`, `api`, `infrastructure`); Milestone 3 ends at `payments` + `processed_events` PostgreSQL persistence and `GET /api/v1/payments/{orderId}` (no outgoing outbox in M3).
- **Provider Strategy + Transaction Boundary**: select payment provider adapter by `currency` from `order-created.v1`, pass `eventId`/`orderId` as provider idempotency key, execute provider calls **strictly outside any DB transaction**, then persist `payments` and `processed_events` atomically.
- **Kafka Consumer & DLT**: validate against `../../contracts/events/order-created.v1.schema.json`, use explicit `AckMode` and `auto-offset-reset=earliest`, zero imports from `order-service`, and route failures via `ErrorHandlingDeserializer` + `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` to custom `order.events.dlt` (>= `order.events` partitions).
- **Integration Tests**: `*IT` classes must use `@Tag("integration")` and shared `static` Testcontainers (`PostgreSQL` + `Kafka`).
