---
trigger: always_on
description: "Core guardrails enforcing English-only codebase, test integrity, microservice isolation, and immutable Flyway migrations."
---
# Core Project Guardrails

1. **English-only codebase:** All source code, identifiers, comments, Javadoc, test names, error messages, log statements, SQL comments, and documentation must be written strictly in English.
2. **Never weaken tests:** Never delete, disable (`@Disabled`), or relax assertions in existing tests to make the build pass. If a test fails, fix the root cause or stop and explain the conflict.
3. **Immutable Flyway migrations:** Never modify existing committed `V*__*.sql` files. Every schema change requires a new versioned migration file.
4. **Strict service isolation:** A service must never connect to another service's database or import classes from another service.
5. **No unapproved dependencies:** Do not add new dependencies to `pom.xml` without prior approval in the implementation plan.