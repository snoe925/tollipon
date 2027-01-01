---
{
  "id": "T018",
  "depends_on": [],
  "capabilities": ["uv"],
  "complexity": "low",
  "risk": "low"
}
---

# Define table policies in Python

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Deliver the native Python objects in the first example, documentation and Docker-free tests. Keep declarations independent of database access. Use ordinary constructors, immutable resolved values and standard-library durations. Keep optional JSON exchange small.

## Acceptance

- Accept optional `ByDate.history_start` as a Python date. Reject datetime values and malformed JSON dates. Prove an omitted start and `None` share an identity, a fixed date changes it, and ISO date exchange preserves it.
- Run the documented factory directly, construct a second policy in a loop and vary its interval. No file, parser, JSON round trip or database connection is needed to create a policy.
- Validate identifiers, stable key order, tier coverage, durations, budget and explicit exclusions. Include malformed inputs, booleans masquerading as integers and invalid terminal tiers.
- Prove the optional JSON round trip preserves equality, ordered fields and duration units. Reject unknown versions, duplicate fields and invalid data. Do not execute configuration text. No YAML dependency.
- Show identical resolved policies have the same identity and changing a tier or key changes it. Preserve existing public calls and default tests. Do not implement scheduling here.
