# Order Platform — Monorepo Context

## Architecture
- Microservices monorepo:
  - `services/order-service` (port 8081): order creation/retrieval REST API + transactional outbox publishing `order.created` (`v1`) to `order.events`.
  - `services/payment-service` (port 8082): idempotent `order.events` Kafka consumer, currency-routed payment processing, `order.events.dlt` recovery, and `GET /api/v1/payments/{orderId}` (see `services/payment-service/AGENTS.md`).
- Tech stack: Java 25, Spring Boot, Maven, PostgreSQL, Flyway, Apache Kafka, Testcontainers.
- Database per Service: each microservice owns its own database (`orders_db`, `payments_db`) and Flyway migrations. Do not create a shared `common-domain` module — event and API contracts live in `contracts/`.
- Asynchronous communication uses the Transactional Outbox pattern, idempotent consumers, and Dead-Letter Topics (DLT).

## Build and Test Commands
Run commands from the target service directory (`services/<service-name>`):
- Fast unit tests, no Docker required (Windows PowerShell): `.\mvnw.cmd test`
<!-- [DISABLED / ARCHIVED — DO NOT FOLLOW]
- Fast unit tests, no Docker required (Windows PowerShell): `.\mvnw.cmd test -q`
-->
- Full verification incl. `*IT` integration tests with Testcontainers (Windows PowerShell): `.\mvnw.cmd verify`
- Linux / CI verification: `./mvnw verify`
- Naming & tags: unit tests end with `Test`/`Tests` (surefire); integration tests requiring Docker end with `IT` (failsafe) and MUST be annotated with `@Tag("integration")`. Do not use `-q` so exact test counts remain visible in stdout.

## Working Guidelines
- Always start with a short implementation plan (files to change, database schema, contracts, edge cases, test cases) and wait for approval before editing code.
- Prefer immutable DTOs (`record`) and `BigDecimal` paired with an explicit currency code for monetary amounts (never `double` or `float`).
- Write all code, comments, tests, logs, SQL migrations, and documentation strictly in English.

## Audit Gates
- Run **1** read-only `code-auditor` instance once for **Plan Audit** (before executing non-trivial step plans) and once for **Diff Audit** (after `.\mvnw.cmd verify` passes at the end of a step). Never fan out parallel auditors.
- **Single-pass only (no re-audit loops)**: after a single audit pass, apply straightforward fixes, re-run `.\mvnw.cmd verify` if code changed, and report the final result to the user without invoking `code-auditor` a second time.
- Audit checklist and verdict contract live in `.agents/agents/code-auditor.md`.
<!-- [DISABLED / ARCHIVED — DO NOT FOLLOW]
- Run **Plan Audit** before presenting/executing non-trivial milestone step plans and **Step Completion Gate (Diff Audit)** before completing a step or opening a PR.
- Launch **1** read-only auditor instance by default (never fan out parallel auditors unless explicitly requested by the user).
- Cap automated fix-and-reaudit cycles at **max 2 loops**; if `CHANGES_REQUESTED` persists, stop and escalate to the user.
- Full audit modes, inputs, checklist, and verdict contract live in `.agents/agents/code-auditor.md`.
-->

## Git Commit Policy
- **Manual Git only**: Never run `git commit`, `git push`, `git commit --amend`, `git rebase`, `git reset --hard`, or open/merge Pull Requests — the user manages all Git state changes manually.
<!-- [DISABLED / ARCHIVED — DO NOT FOLLOW]
- **Explicit trigger only**: Never auto-commit after finishing a step or sub-step; create a commit only when explicitly asked by the user.
- **Pre-commit gate**: For code or configuration changes, require passing `.\mvnw.cmd verify` and a Step Completion Gate Diff Audit verdict of `VERDICT: APPROVE` before committing.
- **Safe staging**: Inspect `git status --short` and stage files explicitly by path; never use `git add -A` or stage untracked scratch files, `.env` files, or IDE metadata.
- **Commit format & reporting**: Write commit messages strictly in English using Conventional Commits (`<type>(<scope>): <concise summary>`), and report the resulting commit hash plus `git status --short`.
- **Forbidden without explicit request**: Never run `git push`, `git commit --amend`, `git rebase`, `git reset --hard`, or open/merge Pull Requests unless the user explicitly asks.
-->