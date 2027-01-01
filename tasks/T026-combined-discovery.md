---
{
  "id": "T026",
  "depends_on": ["T024", "T025"],
  "capabilities": ["uv", "docker"],
  "complexity": "medium",
  "risk": "high"
}
---

# Combine independent signals without duplicate writes

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Only proceed after the owner confirms a combined use case and the write policy. Add a native Python composition for dates, insertion IDs and modification time. Distinguish a signal that finds keys from the standalone insert-only write rule. Require an explicit conflict policy when they differ.

## Acceptance

- Union candidate keys from one consistent view. Use the full composite key, deduplicate and apply each current row once. Test a qualifying insert found by several signals, a backdated insert and an old edit. Show a change missed by every signal.
- An insert-only job may never silently become an upsert job. Reject ambiguous combinations. Preserve target-only rows and verify the optional JSON round trip.
- Retain independent cursors and date coverage. Withhold completion for unfinished inputs. Fail mid-run, reopen and retry. Never certify a whole date from individual rows. Compare measured work with the simplest sufficient single signal.
