---
{
  "id": "T027",
  "depends_on": ["T023"],
  "capabilities": ["uv", "docker"],
  "complexity": "medium",
  "risk": "high"
}
---

# Reduce initial-copy overhead and measure refresh cost

Follow the [measurement guide](../docs/freshness.md) and [coverage contract](../docs/history-controls.md). Keep discovery and policy identity unchanged.

- Allow opt-in groups of up to 32 complete seed dates per DuckDB transaction. Preserve per-date summaries, check times, deadlines and the existing single-date default.
- Test interrupted commits, lost acknowledgments, retries with a new width, empty dates and exact reopened equivalence. Keep automatic checks and manual replay at one date per transaction.
- Time both seed settings over increasing table sizes, then alternate full copies and unchanged refreshes against identical rows. Verify correctness outside the timed section. Keep the large run out of default pytest.
- Publish raw timings, logical reads, versions, repeat counts and a measured interval or explicit lack of crossover. Review workload suitability with the owner before choosing defaults or new signals.
