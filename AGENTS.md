# Repository Guidance

Compatibility: `.agents/` is Antigravity-only (hooks, frontmatter rules, and the `code-auditor` subagent). Other agents must ignore its hook/subagent gates and use [`REVIEW_CHECKLIST.md`](REVIEW_CHECKLIST.md) instead; this root `AGENTS.md` takes precedence on any conflict.

## Shared Rules
- Write all source code, identifiers, comments, tests, logs, SQL comments, and documentation strictly in English.
- Never delete, disable, or weaken tests to make a build pass; fix the root cause or report the conflict.
- Never modify an already committed Flyway `V*__*.sql` migration. Create the next versioned migration for every schema change.
- Keep services isolated: a service must not connect to another service's database or import its classes.
- Do not add Maven dependencies without prior approval in the implementation plan.
- For non-trivial work, use plan mode when available; present a concise plan and wait for approval before editing. Execute approved work one step at a time.
- Manual Git only: do not run mutating Git commands (including commit, push, rebase, reset, merge, or staging); the user manages repository Git state.

## Architecture & References
- `services/order-service` owns `orders_db`; `services/payment-service` owns `payments_db`. Do not add a shared domain module.
- The asynchronous Order–Payment saga contract is [`contracts/saga/order-payment.md`](contracts/saga/order-payment.md).
- Service-specific guidance: [`services/order-service/AGENTS.md`](services/order-service/AGENTS.md) and [`services/payment-service/AGENTS.md`](services/payment-service/AGENTS.md).
- Use [`REVIEW_CHECKLIST.md`](REVIEW_CHECKLIST.md) for portable manual review criteria.
- `.agents/skills/add-event/` is the source for Junie's `.junie/skills/add-event/` copy; update both together.

## Build & Test
Run commands from the target service directory (`services/<service-name>`):
- Windows PowerShell unit tests (no Docker): `.\mvnw.cmd test`
- Windows PowerShell full verification, including Testcontainers integration tests: `.\mvnw.cmd verify`
- Linux/CI full verification: `./mvnw verify`
- Unit tests end in `Test`/`Tests` and run with Surefire; Docker-backed integration tests end in `IT`, carry `@Tag("integration")`, and run with Failsafe. Do not use quiet mode; retain visible test counts.

## Migration Hook Setup
The local pre-commit hook is optional convenience; `--no-verify` bypasses it, and CI is the real migration-immutability guard. To enable it, the user must set the executable bit and configure the hooks directory manually:

```powershell
git update-index --chmod=+x .githooks/pre-commit scripts/*.sh
git config core.hooksPath .githooks
```

These commands are documentation only; agents must not execute them.

## Milestone 4 Contract Freeze & Parallel Worktrees
- The `feat/saga-parallel` base contains the Step 0 contract-freeze commit. Worktree A, `feat/saga-payment-outbox`, changes only `services/payment-service/**` and starts migrations at `V3`; Worktree B, `feat/saga-order-consumer`, changes only `services/order-service/**` and starts migrations at `V4`.
- During parallel work, `contracts/**`, `.agents/**`, `README.md`, `docker-compose.yml`, and `.github/**` are frozen. Change them only in Step 0 or the final integration on `feat/saga-parallel`.
- Never change `contracts/**` in a feature worktree. Apply and verify contract changes on `feat/saga-parallel`, then have the user rebase both worktrees.
- Approved `pom.xml` changes add no Maven coordinates: Worktree B promotes `com.networknt:json-schema-validator:3.0.9` to compile scope and adds schema `<resources>` plus fixture `<testResources>` while retaining existing resources; Worktree A adds fixture `<testResources>` while retaining existing test resources.
- In Worktree B, implement the order state machine first (`V4`, `processed_events`, transitions, tests), then DLT, `DelegatingByTypeSerializer`, and graceful-shutdown hardening. Keep existing `KafkaOutboxEventSender` tests and assertions unchanged.
- Use Testcontainers for isolated parallel work; do not use fixed-port `docker compose up` there. After the user integrates both branches, run `.\mvnw.cmd verify` in both services, then run the re-runnable cross-service E2E smoke check against `docker compose up -d`: assert `PAID`, `.0042` -> `PAYMENT_FAILED`, and unsupported currency (for example `GBP`) remains `CREATED` with payment `404` and an `order.events.dlt` trace. Update shared docs and perform a single-pass diff review. The user performs all Git merges and commits.