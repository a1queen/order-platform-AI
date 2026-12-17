$utf8NoBom = [System.Text.UTF8Encoding]::new($false)

# --- Root AGENTS.md (pruned for D8, <120 lines) ---
$rootAgents = @'
# Repository Guidance

Compatibility: `.agents/` is Antigravity-only (hooks, frontmatter rules, and the `code-auditor` subagent). Other agents must ignore its hook/subagent gates and use [`REVIEW_CHECKLIST.md`](REVIEW_CHECKLIST.md) instead; this root `AGENTS.md` takes precedence on any conflict.

## Shared Rules
- Write all source code, identifiers, comments, tests, logs, SQL comments, and documentation strictly in English.
- Never delete, disable, or weaken tests to make a build pass; fix the root cause or report the conflict.
- Never modify an already committed Flyway `V*__*.sql` migration. Create the next versioned migration, inspect existing migrations before adding indexes, and never use `CREATE INDEX CONCURRENTLY` inside transactional Flyway migrations.
- Keep services isolated: a service must not connect to another service's database or import its classes. Do not add a shared domain module.
- Do not add Maven dependencies without prior approval in the implementation plan.
- Never echo raw untrusted request, header, or cursor values in exception messages, logs, or `ProblemDetail` responses.
- For non-trivial work, use plan mode when available; present a concise plan and wait for approval before editing. Execute approved work one step at a time.
- Manual Git only: do not run mutating Git commands (commit, push, rebase, reset, merge, staging); the user manages repository Git state.
- Always open/run agent sessions from the repository or worktree root, never from a nested `services/<service>` subdirectory.

## Architecture & References
- `services/order-service` owns `orders_db` (port `8081`); `services/payment-service` owns `payments_db` (port `8082`).
- Cross-service saga contract: [`contracts/saga/order-payment.md`](contracts/saga/order-payment.md).
- Service-specific invariants: [`services/order-service/AGENTS.md`](services/order-service/AGENTS.md) and [`services/payment-service/AGENTS.md`](services/payment-service/AGENTS.md).
- Portable review checklist: [`REVIEW_CHECKLIST.md`](REVIEW_CHECKLIST.md).
- Operational workflow & guardrails playbook: [`docs/agent-playbook.md`](docs/agent-playbook.md).
- Skills in `.agents/skills/` are the source for Junie's `.junie/skills/` copies; keep both mirrored on every edit.

## Build & Test
Run commands from the target service directory (`services/<service-name>`):
- Windows PowerShell unit tests (no Docker): `.\mvnw.cmd test`
- Windows PowerShell full verification (unit + ArchUnit + Testcontainers ITs): `.\mvnw.cmd verify`
- Linux/CI full verification: `./mvnw verify`
- Never report a task done after running only targeted tests (`-Dtest` / `-Dit.test`); full verification against a live Docker daemon is mandatory.
- Unit tests end in `Test`/`Tests` (Surefire); integration tests end in `IT`, carry `@Tag("integration")`, and run with Failsafe. Do not use quiet mode; retain visible test counts.

## Hooks & Migration Guards
- Never invoke IDE hook scripts (such as `scripts/flyway-migration-guard.ps1`) manually from the terminal — they expect JSON on `stdin` and will hang.
- Local Git pre-commit hook setup is optional convenience (CI is the real migration-immutability guard); agents must not execute these commands:

```powershell
git update-index --chmod=+x .githooks/pre-commit scripts/*.sh
git config core.hooksPath .githooks