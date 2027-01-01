---
{
  "id": "T022",
  "depends_on": ["T020", "T021"],
  "capabilities": ["uv", "docker"],
  "complexity": "high",
  "risk": "high"
}
---

# Refresh selected PostgreSQL dates into DuckDB

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Implement the proposed preview and sync calls for the account-history mapping only. Combine the T019 planner, T020 fixture and T021 coverage store. Use the [checkpoint contract](../docs/source-checkpoints.md) for writer ownership, a consistent source snapshot and progress committed with data. Reuse current fixtures. Avoid a general adapter or scheduler.

## Acceptance

- Run both full and limited seeds. Assert preview and every result show the same inclusive start and excluded interval. Check bound predicates on discovery, summaries and payloads. Never scan excluded history to count it. Reject an out-of-scope manual replay before mutation.
- Run the Python example directly. Preview changes neither database and creates no file. Sync replans under ownership. Prove equivalent selection for an optionally restored JSON policy.
- Seed all history by default. Restrict summary SQL to selected dates **before** hashing, order by the full key, and bind values. Inspect predicates or captured queries. Unchanged checked dates advance coverage with zero payload and zero replica row writes.
- Check a recent correction, a daily correction, a historical correction, a backfill, a missing date and a newly empty date. Assert exact reopened rows, summary scope, check times, deadlines, budget and counts. Preserve destination-only rows.
- Validate the fixed schema before trusting progress. Refuse unsupported conversions or unsafe boundaries. Preserve existing user APIs. Document query plans, coverage limits and how an owner requests a bounded replay without advancing unrelated work.
