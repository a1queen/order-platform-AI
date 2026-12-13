---
trigger: glob
globs: "**/db/migration/*.sql"
---

# PostgreSQL & Flyway Migration Rules

- Never modify an already committed `V*__*.sql` migration file. Always create the next sequential version.
- The `PreToolUse` Flyway migration guard hook is intentional and must never be bypassed, disabled, or worked around via shell commands or indirect scripts.
- Use `NUMERIC(19, 4)` for all monetary amounts.
- Use `VARCHAR(n)` with regex/length `CHECK` constraints instead of `CHAR(n)` to avoid PostgreSQL `bpchar` validation mismatches under Hibernate `ddl-auto=validate`.
- Use `TIMESTAMPTZ` (UTC) for all timestamp columns.
- Do not create redundant indexes: if a `PRIMARY KEY` or `UNIQUE` constraint already starts with column `X`, do not add a separate single-column index on `(X)`.
- For queue/outbox tables, create a partial index covering only active rows (e.g., `WHERE status = 'PENDING'`) ordered by the polling columns.
- Avoid rigid `CHECK (status IN (...))` constraints on domain workflow statuses that will evolve across milestones unless the value set is strictly technical and fixed.
