---
name: add-migration
description: Create and verify a Flyway PostgreSQL migration in order-service or payment-service while preserving schema invariants, reservations, and transactional safety.
---

# Add Flyway Migration

Use this skill whenever adding a new SQL migration under `services/<service>/src/main/resources/db/migration/`.

## 1. Pre-flight & Version Selection
1. List all existing files in `services/<service>/src/main/resources/db/migration/` and inspect the latest migrations (`V2`–latest) to avoid duplicate indexes or conflicting constraints.
2. Check `contracts/saga/order-payment.md` (Section 7 — *Milestone 5 Contract Reservations*) for reserved migration numbers before naming the file.
3. Name the file strictly `V<N>__<short_snake_case_description>.sql` (double underscore).
4. **Never** modify, rename, or delete already-committed migrations (`V1`..`V4`, `V6`, etc.).
5. If adding a reserved lower version (`V5`) after a higher version (`V6`) already exists on `main`, verify that fresh Testcontainers execution runs `V1..V4, V5, V6` cleanly, and note in the summary that any persistent local Docker volume created after `V6` requires `docker compose down -v`.

## 2. PostgreSQL & Flyway Safety Rules
- **No `CONCURRENTLY`:** Never use `CREATE INDEX CONCURRENTLY` or `DROP INDEX CONCURRENTLY`. Flyway executes migrations inside transactions by default and PostgreSQL rejects `CONCURRENTLY` inside a transaction block.
- **Explicit names:** Name every constraint (`ck_<table>_<rule>`, `fk_<table>_<ref>`, `uq_<table>_<cols>`) and every index (`idx_<table>_<purpose>`).
- **Safe `NOT NULL` additions:** When adding a `NOT NULL` column to an existing table that may contain rows, add it nullable (or with a safe default), backfill existing rows, and then set `NOT NULL`.
- **Flexible status columns:** Keep status columns as `VARCHAR(32)` (with optional regex format check) rather than rigid `CHECK (status IN (...))` lists so future saga states do not require destructive constraint drops.
- **Type parity with Java/JDBC:** Use `TIMESTAMPTZ` for `Instant`, `NUMERIC(19, 4)` for monetary amounts, and `UUID` for identifiers.
- **Partial & batch-friendly indexes:** Prefer targeted partial indexes (e.g. `WHERE status = 'CREATED'` or `WHERE status = 'PUBLISHED'`) to minimize write amplification on hot tables.

## 3. Mandatory Verification
1. Run the repository migration guard script if present (`scripts/flyway-migration-guard.ps1` or `check-migrations`).
2. Run full `./mvnw verify` (or `mvnw.cmd verify`) for the modified service with Docker running so Flyway executes the migration against real PostgreSQL Testcontainers.
3. Run `git diff --check` and confirm no whitespace or line-ending issues.
