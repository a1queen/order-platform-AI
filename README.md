# order-platform-AI

Event-driven order processing platform built as a microservices monorepo.

## Tech stack

Java 25 · Spring Boot 4 · Maven · PostgreSQL 17 · Flyway · Apache Kafka 4.3 · Testcontainers

## Repository structure

```
.
├── .agents/                 # AI agent context, rules and hooks
├── .github/workflows/       # CI pipeline (GitHub Actions)
├── contracts/               # Shared event / API contracts (no shared code modules)
├── infra/postgres/          # Database bootstrap scripts for local development
├── scripts/                 # Helper scripts
├── services/
│   ├── order-service/       # Port 8081, database: orders_db
│   └── payment-service/     # Port 8082, database: payments_db
└── docker-compose.yml       # Local infrastructure (PostgreSQL + Kafka)
```

Each service is an independent Maven project with its own Maven Wrapper, database and Flyway migrations.

## Prerequisites

- JDK 25+
- Docker (required for local infrastructure and Testcontainers-based integration tests)

## Local development

Start the infrastructure:

```powershell
docker compose up -d
```

Run a service (from `services/<service-name>`):

```powershell
.\mvnw.cmd spring-boot:run      # Windows
./mvnw spring-boot:run          # Linux / macOS
```

Connection settings can be overridden with environment variables
(e.g. `ORDER_DB_URL`, `PAYMENT_DB_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `SERVER_PORT`).

> The `infra/postgres/init-dbs.sql` script runs only when the PostgreSQL volume is empty.
> To re-run it, use `docker compose down -v`.

## Tests

Run from `services/<service-name>`:

| Command                             | Scope                                                     |
|-------------------------------------|-----------------------------------------------------------|
| `.\mvnw.cmd test`                   | Unit tests (`*Test`, `*Tests`) – no Docker required       |
| `.\mvnw.cmd verify -DskipUnitTests` | Integration tests only (`*IT`) using Testcontainers       |
| `.\mvnw.cmd verify`                 | Unit + integration tests (`*IT`) using Testcontainers     |

CI runs `./mvnw verify` for every service on each push and pull request to `main`.
