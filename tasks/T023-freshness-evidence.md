---
{
  "id": "T023",
  "depends_on": ["T022"],
  "capabilities": ["uv", "docker"],
  "complexity": "medium",
  "risk": "medium"
}
---

# Prove restart behavior and measure the cost of freshness

Read the [table policy proposal](../docs/table-policies.md) and [roadmap](../docs/roadmap.md#4-table-refresh-policies).

Independently exercise the public Python calls with the T020 data. Add small regression cases and an opt-in measurement report. Keep production defaults unchanged. This is a decision point before extending the approach to other signals or engines.

## Acceptance

- Measure full and limited initial copies separately. Verify the boundary after failure and retry, an older late insert and an explicit expansion. Use independent expected keys to distinguish intentional exclusions from missed eligible rows.
- Run the proposal's acceptance examples with a controlled clock. Inject failure before commit, after a real commit with lost acknowledgment, and during summary enumeration. Reopen and independently verify coverage, quota, rows and retry behavior.
- Compare full copy, summaries over all dates and selected dates under identical seeded changes. Include unchanged, clustered, scattered, backdated, large-gap and deliberately excluded changes. Demonstrate a missed old correction becomes visible after a historical check.
- Report commands, versions, seed, repeats, query plans, source logical reads, CPU if available, elapsed time, payload and summary bytes, writes, coverage age and missed deadlines. Label estimates and unavailable metrics. Use a separate comparison to quantify omissions.
- Explain where work was saved, where the source still scanned history and when full coverage is preferable. No SQL Server claims. Record the owner's follow-up decision before further implementation.
