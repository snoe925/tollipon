# 0003 — Python table policies and refresh timing

**Owner direction accepted on 2027-01-01.** See the [roadmap](../roadmap.md#4-table-refresh-policies) for implementation status.
[Planning issue #30](https://github.com/snoe925/tollipon/issues/30) tracks this documentation.

## Decision

A table owner can tell Tollipon where changes occur and how long the replica may wait to revisit them. Allow checks within minutes for recent data, once a day for older data and on a longer interval for history. Let the owner choose these intervals per table. A limited test copy may explicitly skip history. Keep full coverage available when the change pattern is unknown.

Python is the primary interface. A user can define a policy in ordinary Python, build several with a function or loop and pass the resulting objects directly to the planner and sync operation. JSON is optional for persisting or exchanging a resolved policy. No YAML configuration or conversion step is required.

## Consequences

- Choose which source rows to examine **before** computing source summaries. Preserve [one-way replication](0001-one-way-replication.md), source-only hashes, safe retries, independent replica progress and retained destination-only rows.
- Show what was checked, what remains overdue and what the owner chose to ignore. A successful recent run cannot certify all history. A schedule expresses a target. Actual coverage depends on invocation frequency, source access and the available work budget.
- Keep row selection separate from value conversion. Keys and positions must stay exact. Document precision and encoding limitations. Never infer permission to lose values from a relaxed schedule.
- Keep the existing APIs and behavior for callers without a policy. A watcher can invoke the same Python operation as a developer.

## Proposed details

The [worked example and acceptance cases](../table-policies.md) propose names, thresholds, scheduling rules and a first PostgreSQL to DuckDB experiment. These choices remain open to review. The [roadmap](../roadmap.md#4-table-refresh-policies) lists the tasks. Publishing this decision does not restart implementation.
