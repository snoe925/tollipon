---
{
  "id": "T025",
  "depends_on": ["T023"],
  "capabilities": ["uv", "docker"],
  "complexity": "medium",
  "risk": "high"
}
---

# Discover changes by modification time

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

After review of T023, add the proposed Python ByModified option and its optional JSON representation. Use an indexed source-maintained modification time and a stable full key. Keep the cursor in an exact source representation.

## Acceptance

- Read a frozen half-open interval with overlap from the last completed boundary. Page deterministically by timestamp and full key within one stable view. Exercise equal timestamps across pages, an exact upper-bound timestamp and a long outage.
- Cover inserts and updates to old rows, late commits within and outside overlap, nulls, stale stamps and precision loss. Reject unsupported cursors before progress changes. Report which omissions remain possible.
- Prove a failed page and lost acknowledgment cannot skip later tied rows or advance incomplete progress. Verify independent rows after retry. Record the source plan and measured reads.
