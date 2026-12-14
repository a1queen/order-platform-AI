# Antigravity-Specific Guidance

For shared repository guidance, follow the root [`AGENTS.md`](../AGENTS.md).

## Antigravity Audit Gates
- Run one read-only `code-auditor` instance for **Plan Audit** before executing a non-trivial step plan and once for **Diff Audit** after verification passes at the end of a step. Never fan out parallel auditors.
- **Single-pass only (no re-audit loops):** after one audit pass, apply straightforward fixes, re-run verification if code changed, and report the final result without invoking `code-auditor` again.
- Audit checklist and verdict contract live in `.agents/agents/code-auditor.md`.