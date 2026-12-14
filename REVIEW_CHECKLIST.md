# Manual Review Checklist

Use this checklist for portable, read-only reviews when the Antigravity `code-auditor` gate is unavailable.

- **Architecture:** Respect each service's hexagonal boundaries and database ownership; avoid cross-service imports and shared domain coupling.
- **Migrations and transactions:** Preserve committed Flyway migrations; use a new sequential migration for schema changes. Keep business state, outbox, and idempotency writes atomic, and perform no external I/O inside an open database transaction.
- **Messaging and idempotency:** Validate event contracts and headers, preserve per-aggregate ordering, classify retryable failures correctly, route poison records to the correct DLT, and make duplicate delivery safe.
- **Tests:** Preserve existing assertions and test coverage; cover relevant success, failure, concurrency, and edge cases. Integration tests must follow the service's Testcontainers and `@Tag("integration")` conventions.
- **English-only hygiene:** Keep identifiers, comments, logs, SQL, and documentation in English; remove debug artifacts and avoid silently swallowing exceptions.

## Ready-to-Paste Review Prompt

```text
Review this change read-only against the root AGENTS.md, the applicable service guidance, and REVIEW_CHECKLIST.md. Do not edit files or run mutating Git commands. Inspect the relevant diff and test evidence, then report findings grouped as BLOCKER, WARNING, or NIT. Cite exact file paths and line numbers for findings. State “None” for any severity with no findings, and end with VERDICT: APPROVE if there are no BLOCKERs or VERDICT: CHANGES_REQUESTED otherwise.
```