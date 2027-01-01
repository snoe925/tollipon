---
{
  "id": "T021",
  "depends_on": ["T013", "T019"],
  "capabilities": ["uv"],
  "complexity": "medium",
  "risk": "high"
}
---

# Persist selective coverage safely in DuckDB

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Read the [checkpoint contract](../docs/source-checkpoints.md). Extend destination metadata for complete date units, source-view times, next deadlines, completed recent window and UTC history budget. Keep the existing whole-table reader and its checkpoint scope separate. Test with real file-backed DuckDB.

## Acceptance

- Persist a limited binding even with no eligible rows. Reopen and verify that no earlier date is marked checked or empty. Require explicit rebootstrap to widen, narrow or remove the start. Preserve existing rows on narrowing.
- Commit a unit's data, source summary, check time and applicable quota together. Store an examined empty date without a live digest. Never retire unvisited dates or partial units. Preserve extra rows.
- Reopen after rollback, interrupt mid-window and simulate commit success followed by a lost acknowledgment. Verify persisted rows, remaining dates and quota independently. Never advance a window past uncommitted work.
- Preserve writer ownership, scope isolation and existing recovery behavior. Reject incompatible policy reuse until explicit rebootstrap. Protect managed files against baseline writes that could leave stale progress.
- Reproduce incremental A, baseline B, source returns to A. Require a clean refusal before the unsafe write or atomic invalidation followed by correct replay. Recheck the first-copy API and the original fresh-file baseline.
