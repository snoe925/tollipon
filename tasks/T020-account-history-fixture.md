---
{
  "id": "T020",
  "depends_on": ["T013"],
  "capabilities": ["uv", "docker"],
  "complexity": "medium",
  "risk": "low"
}
---

# Build a reproducible account-history reference

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Use disposable PostgreSQL and file-backed DuckDB. Supply a small seeded fixture for integration tests and a larger opt-in measurement command. Use a non-null DATE, signed BIGINT account ID, composite primary key in that order and an exactly comparable balance such as integer cents. Keep expected rows independent of production conversion and selection code.

## Acceptance

- Include the same account immediately before, on and after the proposed start, an older late insert and a case where every source row predates the start. Provide independent full and limited expected sets.
- Generate 730 calendar dates with recurring IDs, including an ID above 2^53. Add an empty date, unequal daily volumes, recent edits, a historical edit, an older backfill, a missing source row and an extra destination row as explicit scenarios.
- Record exact expected keys and values after each step. Distinguish expected stale data from incorrect writes, missing keys and retained extras.
- Supply reproducible full-copy and all-date source-summary controls on identical data. Record seed, size, commands, source reads and rows transferred. Keep large runs out of default pytest. No changes to the existing user fixture or runtime defaults.
- This is the account-history control for T023. Leave [T016](T016-range-experiments.md) and its broader comparison unchanged.
