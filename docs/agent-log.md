# Milestone 5 Agent Log

Use one row per Milestone 5 task. Record defect counts as the number of distinct confirmed defects found, not the number of review comments about the same defect.

| Date | Stream / Task | Model | Mode | Iterations | Resets (D11) | Self-Review Defects | 2nd-Agent Review Defects | Wall Time (min) | Skill Used | Notes / Takeaway |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| 2026-12-15 | Step 0: Contract & agent-log | <użyty model> | Plan -> Exec | 1 | 0 | 0 | N/A | <czas w min> | none | 3 drobne korekty doprecyzowane na etapie planu przed edycją |
### Counting Definitions

- **Iterations**: Count one for the initial implementation and review pass, then add one for each subsequent revision pass prompted by a finding. Multiple tool calls within the same pass count as one iteration.
- **Wall Time (min)**: Elapsed wall-clock minutes from receipt of the initial task prompt until a clean commit containing the task changes. Include all elapsed time, including review and waits; do not pause the clock. Record the value after the user creates the commit.
- **Resets (D11)**: Count each deliberate restart from scratch that discards the prior task approach or context. Do not count ordinary revision passes, focused corrections, or retries that continue from the existing work.
- **Defect counts**: Count each distinct confirmed defect once in the applicable review column; do not count repeated comments about the same defect.
- **Skill Used**: Record the skill name/path actually used, or `None` when no skill was used.