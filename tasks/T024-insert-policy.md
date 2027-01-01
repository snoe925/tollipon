---
{
  "id": "T024",
  "depends_on": ["T023"],
  "capabilities": ["uv", "docker"],
  "complexity": "medium",
  "risk": "medium"
}
---

# Support insert-only tables with an insertion ID

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

After review of T023, add the proposed Python InsertsOnly option and its optional JSON representation. Target a single increasing integer insertion column and a stable key. Progress belongs to the destination binding. Keep update discovery out of scope.

## Acceptance

- Bind a frozen upper bound and reread the chosen number of ID values, including gaps. Use exact integer arithmetic and test signed limits. New visible keys are inserted once. Existing keys retain their prior values on replay.
- Demonstrate ID 102 visible before 101 with and without helpful overlap. Report the possibility of late arrivals outside the overlap. Test an empty table and an independent destination-only maximum.
- Advance only after durable application. Verify failure, reopen, replay, incompatible policy changes and preservation of target-only rows. Document the assumption needed to rely on ID order.
