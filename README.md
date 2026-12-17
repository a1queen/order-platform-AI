# Order Platform AI

Event-driven microservices platform implementing an asynchronous **Order–Payment Saga** with Hexagonal Architecture, Transactional Outbox, idempotent Kafka consumers, keyset pagination, and operational retention workers.

## Architecture

Two strictly isolated Spring Boot microservices communicating exclusively via Apache Kafka and owning separate PostgreSQL databases (no shared domain module, no cross-database access):

```mermaid
flowchart LR
    Client["Client (REST)"] -->|POST/GET /api/v1/orders| OS["order-service (:8081)"]
    OS --> ODB[("orders_db\nPostgreSQL 17\nFlyway V1–V6")]
    OS -->|outbox -> order.events| K1(("Kafka:\norder.events"))
    K1 --> PS["payment-service (:8082)"]
    Client -->|GET /api/v1/payments/{orderId}| PS
    PS --> PSP["CurrencyRoutingPaymentGateway\nPLN -> BLIK | EUR/USD -> STRIPE_CARD"]
    PS --> PDB[("payments_db\nPostgreSQL 17\nFlyway V1–V5")]
    PS -->|outbox -> payment.events| K2(("Kafka:\npayment.events"))
    K2 --> OS
    PS -.->|malformed / unsupported currency / exhausted retries| DLT1(("order.events.dlt"))
    OS -.->|malformed / contract violations| DLT2(("payment.events.dlt"))
```

| Service | Port | Database | Responsibilities |
| :--- | :---: | :--- | :--- |
| `services/order-service` | `8081` | `orders_db` | Idempotent order creation, keyset-paginated listing, `order.events` outbox, `payment.events` consumer, `CREATED` expiration & retention workers |
| `services/payment-service` | `8082` | `payments_db` | Idempotent payment settlement, currency-based PSP routing, `payment.events` outbox, payment lookup API, retention worker |

## Key Features

- **Hexagonal Architecture (Enforced):** Pure Java `domain` and `application` layers separated from `api` and `infrastructure`, verified automatically by `HexagonalArchitectureTest` (ArchUnit).
- **Transactional Outbox & Idempotent Consumers:** Atomic persistence of state changes and outbox events paired with `processed_events` deduplication and race-safe `SELECT ... FOR UPDATE` order transitions (`CREATED` -> `PAID` / `PAYMENT_FAILED` / `EXPIRED`).
- **Strict Event Contracts & DLT Routing:** Offline JSON Schema validation (Draft 2020-12) with strict header verification (`event-id`, `event-type`, `schema-version`), bounded retries for transient errors, and immediate routing of poison pills and permanent contract errors to lowercase `.dlt` topics.
- **Fail-Closed Payment Providers:** Simulated providers (`BLIK` for `PLN`, `STRIPE_CARD` for `EUR`/`USD`) are disabled by default (`payment.providers.simulated.enabled=false`). Local manual runs require setting `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true`.
- **Keyset-Paginated Listing:** `GET /api/v1/orders` ordered by `(created_at DESC, id DESC)` with microsecond-truncated cursors (`ChronoUnit.MICROS`) and `ProblemDetail` (`400 Bad Request`) error responses that never echo untrusted raw input.
- **Operational Readiness:** Batched order expiration and outbox/`processed_events` retention workers, dedicated PostgreSQL indexes, graceful shutdown, and Spring Boot Actuator health probes.

## Quick Start (Local E2E)

### Prerequisites
- Docker Desktop / Docker Engine
- JDK matching `pom.xml` (Maven Wrapper `./mvnw` / `.\mvnw.cmd` is included in each service)

### 1. Start Infrastructure (PostgreSQL + Kafka)
```powershell
docker compose up -d
```

### 2. Start `order-service` (Terminal 1)
```powershell
cd services/order-service
.\mvnw.cmd spring-boot:run
```

### 3. Start `payment-service` with Simulated Providers Enabled (Terminal 2)
```powershell
cd services/payment-service
$env:PAYMENT_PROVIDERS_SIMULATED_ENABLED = "true"
.\mvnw.cmd spring-boot:run
```
*(Linux/macOS: `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true ./mvnw spring-boot:run`)*

### 4. Smoke Test the Saga (Terminal 3)
Create an order (`PLN` routes to `BLIK`; `EUR`/`USD` routes to `STRIPE_CARD`):
```powershell
$customerId = [guid]::NewGuid().ToString()
$body = @{
    customerId = $customerId
    currency   = "PLN"
    items      = @(@{ productId = [guid]::NewGuid().ToString(); quantity = 1; unitPrice = 25.25 })
} | ConvertTo-Json -Depth 4

$created = Invoke-RestMethod -Method Post -Uri "http://localhost:8081/api/v1/orders" `
    -ContentType "application/json" `
    -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } `
    -Body $body

Start-Sleep -Seconds 2
Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/v1/orders/$($created.id)"
Invoke-RestMethod -Method Get -Uri "http://localhost:8082/api/v1/payments/$($created.id)"
Invoke-RestMethod -Method Get -Uri "http://localhost:8081/api/v1/orders?customerId=$customerId&limit=10"
```

### Deterministic Payment Simulation Rules
When `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true`, `amount.remainder(0.01)` deterministically controls payment outcomes:
- `.0042` -> Permanent provider decline (`Payment: FAILED`, `Order: PAYMENT_FAILED`)
- `.0053` -> Transient provider failure (bounded retries, then routed to `order.events.dlt`)
- Unsupported ISO-4217 currency (e.g., `GBP`) -> Routed immediately to `order.events.dlt` (`Order` stays `CREATED`, `GET /api/v1/payments/{orderId}` returns `404`)
- Any other valid scale-4 amount -> Success (`Payment: SUCCEEDED`, `Order: PAID`)

### Stop & Reset Local State
```powershell
docker compose down -v
```

## Testing & Verification

Run from each service directory (`services/order-service` and `services/payment-service`):

- **Unit, Contract & ArchUnit tests (no Docker):**
  ```powershell
  .\mvnw.cmd test
  ```
- **Full verification including Testcontainers integration tests (requires running Docker):**
  ```powershell
  .\mvnw.cmd verify
  ```
  *(Linux/CI: `./mvnw verify`)*

> **Docker Build Context:** Both services package shared JSON Schemas from `contracts/events` via Maven `<resources>`. Build service Docker images using the **repository root** as the build context.

## Repository Structure & Documentation

- `services/order-service/` — Order microservice ([service invariants](services/order-service/AGENTS.md))
- `services/payment-service/` — Payment microservice ([service invariants](services/payment-service/AGENTS.md))
- `contracts/saga/order-payment.md` — Cross-service saga contract, state machines, and failure matrices
- `contracts/events/` — JSON Schemas (`*.schema.json`) and golden contract fixtures (`examples/`)
- `AGENTS.md` — Shared AI-assisted development rules and build gates
- `docs/agent-playbook.md` — Operational workflow and deterministic guardrails distilled during development
- `REVIEW_CHECKLIST.md` — Portable manual code review checklist
