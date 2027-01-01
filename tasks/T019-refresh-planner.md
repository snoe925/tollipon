---
{
  "id": "T019",
  "depends_on": ["T018"],
  "capabilities": ["uv"],
  "complexity": "medium",
  "risk": "low"
}
---

# Plan due dates with an injected clock

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Implement a deterministic Python planner over resolved policies, source date bounds, a frozen UTC time and an in-memory coverage snapshot. Return ordered dates, reasons, deadlines, capacity and exclusions. No SQL, persistence, background service or sleeps.

## Acceptance

- Apply the inclusive start before selection. Test start equal to today, a future start, an empty eligible slice and catch-up across the boundary. Out-of-scope dates create no work, backlog or budget charge. Distinguish them from a disabled tier.
- Exercise ages 0, 7, 8, 30 and 31. Test just before, at and after all three intervals. Preserve pending work across tier transitions.
- Cover initial load, an empty source, same-day replay, a new earlier minimum, a fourteen-day gap and overlapping catch-up work. Count each selected date once.
- Test a steady 730-date set with 25 historical checks per day, an insufficient budget of 20, an exhausted budget, day rollover and an explicit exclusion. Show distinct reasons for due, deferred and excluded work. No historical quota may block recent checks.
- Demonstrate identical inputs produce identical plans without mutating progress. A new invocation must account for previously consumed quota.
