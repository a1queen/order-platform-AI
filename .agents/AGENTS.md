# Order Platform — Monorepo Context

## Architecture
- Microservices monorepo: `services/order-service` (port 8081) and `services/payment-service` (port 8082).
- Tech stack: Java 25, Spring Boot, Maven, PostgreSQL, Flyway, Apache Kafka, Testcontainers.
- Database per Service: each microservice owns its own database (`orders_db`, `payments_db`) and Flyway migrations. Do not create a shared `common-domain` module — event and API contracts live in `contracts/`.
- Asynchronous communication uses the Transactional Outbox pattern, idempotent consumers, and Dead-Letter Topics (DLT).

## Build and Test Commands
Run commands from the target service directory (`services/<service-name>`):
- Fast unit tests, no Docker required (Windows PowerShell): `.\mvnw.cmd test -q`
- Full verification incl. `*IT` integration tests with Testcontainers (Windows PowerShell): `.\mvnw.cmd verify`
- Linux / CI verification: `./mvnw verify`
- Naming & tags: unit tests end with `Test`/`Tests` (surefire); integration tests requiring Docker end with `IT` (failsafe) and MUST be annotated with `@Tag("integration")`.

## Working Guidelines
- Always start with a short implementation plan (files to change, database schema, contracts, edge cases, test cases) and wait for approval before editing code.
- Prefer immutable DTOs (`record`) and `BigDecimal` paired with an explicit currency code for monetary amounts (never `double` or `float`).
- Write all code, comments, tests, logs, SQL migrations, and documentation strictly in English.
