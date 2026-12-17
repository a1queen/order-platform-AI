@'
# AI-Assisted Engineering Playbook

Operational checklist distilled from Milestone 5 (`order-service` + `payment-service`).

## 1. Pre-Flight Checklist (Before Opening an Agent Session)
- Verify Docker daemon is running (`docker info --format "{{.ServerVersion}}"`). Never ask an agent to write Testcontainers ITs blind without a live Docker engine.
- Start from a clean `main` (`git status --short`) and isolate each stream in its own `git worktree` and fresh chat session (`1 stream = 1 worktree = 1 session`).
- Confirm the IDE/agent workspace points to the worktree directory, not the main checkout.

## 2. Prompting & Plan Gate (`Plan: ON`)
- **Contract-first:** specify domain invariants, state transitions, and failure modes by referencing `contracts/` instead of dictating class/method names.
- **Explicit negative scope:** list untouched directories, migrations, and Git restrictions (`Never run mutating Git commands`).
- **Silent-assumptions audit before approval:** check every plan for unspecified defaults before typing `Approved`:
  - Pagination/API limits, error status codes (`400 ProblemDetail`), and empty-result behavior.
  - Time precision across boundaries (truncate Java `Instant` cursors to `ChronoUnit.MICROS` for PostgreSQL `TIMESTAMPTZ`).
  - Transaction boundaries (short `@Transactional` / `REQUIRES_NEW` per batch in `infrastructure.persistence`, never in `application`).
  - Background scheduler toggles disabled in test `application.properties` so background ticks do not race with unrelated ITs.

## 3. Verification & Diff Audit (Before Merging)
- **Full build only:** require full `.\mvnw.cmd verify` (unit + ArchUnit + Testcontainers ITs) and `git diff --check`; never accept a targeted `-Dit.test` run as final proof.
- **Beware shared test state:** in Kafka/DB integration tests sharing topics or containers, filter assertions by unique correlation/order IDs rather than asserting exact total topic counts.
- **PostgreSQL & Flyway checks:**
  - No `CREATE INDEX CONCURRENTLY` inside transactional Flyway migrations.
  - Seed realistic row counts before asserting index usage with `EXPLAIN` (tiny tables legitimately choose `Seq Scan`).
- **Never trust summaries alone:** inspect `git diff` manually to catch collateral edits (e.g., accidentally deleted Javadocs) and verify data safety (no raw header/cursor values echoed in exceptions or `ProblemDetail`).

## 4. Tooling Hygiene
- Keep skills mirrored across tools (`.agents/skills/` <-> `.junie/skills/`) and verify parity via file hash.
- Do not call IDE hook scripts (`scripts/flyway-migration-guard.ps1`) manually from CLI commands.
- After re-ordering or inserting earlier Flyway migration versions on `main`, reset local volumes with `docker compose down -v` before live E2E runs, and set `PAYMENT_PROVIDERS_SIMULATED_ENABLED=true` for local `payment-service` E2E verification.
'@ | Set-Content -Path C:\projekty\order-platform-AI\docs\agent-playbook.md -Encoding UTF8