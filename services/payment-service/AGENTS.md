# Payment Service — Context & Invariants

For shared repository rules and verification gates, follow root [`../../AGENTS.md`](../../AGENTS.md). For cross-service saga contracts, follow [`../../contracts/saga/order-payment.md`](../../contracts/saga/order-payment.md).

## Service Boundaries & Schema
- Base package: `com.orderplatform.payment_service` (`domain`, `application`, `api`, `infrastructure`; hexagonal boundaries enforced by ArchUnit).
- Strict isolation: zero imports from `order-service`, dedicated `payments_db`, port `8082`.
- Flyway migrations `V1`–`V5` are immutable (`payments`, `processed_events`, `outbox_events`, retention indexes). Never modify applied migrations.
- Classpath event schemas are packaged from `../../contracts/events` via Maven `<resources>` (Docker builds must use the **repository root** as build context). `order-created.v1.schema.json` enforces `"additionalProperties": false` — any producer field addition requires a `v2` schema.

## Critical Transaction & Idempotency Boundary
1. Deduplicate (`processed_events` by `eventId`, existing payment by `orderId`) in a short read **before** calling any provider.
2. Invoke external payment providers **strictly outside any open DB transaction** (never hold a JDBC connection across provider I/O).
3. Persist `processed_events` -> `payments` -> `outbox_events` (flush in this order) atomically inside a single short `@Transactional` (`REQUIRED`). On duplicate `orderId` race with a new `eventId`, roll back the speculative outbox row and record only `processed_events` in a separate short transaction.
- `orderId` is the 1:1 business payment & provider idempotency key (`payments.order_id UNIQUE`); `eventId` is the Kafka deduplication key (`processed_events.event_id PK`).

## Payment Providers (Fail-Closed Simulation)
- Currency routing (`CurrencyRoutingPaymentGateway`): `PLN` -> `BLIK`, `EUR`/`USD` -> `STRIPE_CARD`.
- Simulated providers are **fail-closed** (`payment.providers.simulated.enabled=false` by default). Local runs require `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true`.
- Sub-cent fault rules (`amount.remainder(0.01)`): `0.0053` -> `TransientPaymentProviderException`; `0.0042` -> `PermanentPaymentProviderException`; all other valid scale-4 values succeed. Programmatic fault overrides belong only in `src/test`.
- Future real HTTP PSP adapters must enforce bounded timeouts (`connectTimeout <= 2s`, `readTimeout <= 3s`) to stay within the `max.poll.interval.ms` budget in `application.properties`, and sanitize/truncate `failureReason` to `<= 512` chars (no PII/secrets).

## Kafka `order.events` Outcome Matrix
- **Succeeded** -> persist `ProcessedEvent` + `Payment(SUCCEEDED)` + `payment.succeeded` outbox; ack.
- **`PermanentPaymentProviderException`** -> persist `ProcessedEvent` + `Payment(FAILED)` + `payment.failed` outbox; ack.
- **`TransientPaymentProviderException`** -> do **not** write DB; bubble to `DefaultErrorHandler` for bounded retries, then route to `order.events.dlt`.
- **`UnsupportedCurrencyException`**, **`PaymentDomainValidationException`**, deserialization or schema/header validation error -> do **not** create a `payments` row; route **immediately (0 retries)** to lowercase `order.events.dlt` (never Spring's default `.DLT`).
- **Unknown present `event-type`** -> log at `DEBUG` and ack cleanly; missing/blank `event-type` or unsupported `schema-version` -> immediate DLT.
- **Duplicate `eventId`** -> idempotent skip & ack.

## Testing Rules
- Unit tests (`*Test`/`*Tests`): `.\mvnw.cmd test` (no Docker).
- Integration tests (`*IT`): `.\mvnw.cmd verify`, MUST carry `@Tag("integration")`, and MUST reuse static singleton Testcontainers (`postgres:17-alpine`, `apache/kafka:4.3.1`).
- Keep background schedulers (`payment.outbox.scheduling-enabled`, retention) disabled in `src/test/resources/config/application.properties`.