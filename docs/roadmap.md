# One-way replication roadmap

**Policy work resumed (2027-01-01).** The owner authorized a combined implementation step for the [table policy plan](#4-table-refresh-policies). [Issue #34](https://github.com/snoe925/tollipon/issues/34) covers T018 and T019 together. The owner subsequently authorized T014–T016 in [issue #46](https://github.com/snoe925/tollipon/issues/46). External agent dispatch remains on hold. A task file or merged dependency alone never authorizes dispatch.

## 1. Full-scan reference

**Accepted 2027-01-01:** [T009 PR #17](https://github.com/snoe925/tollipon/pull/17) merged and [main CI](https://github.com/snoe925/tollipon/actions/runs/53169738921) passed all five jobs on the first reproducible real-database milestone.

The first milestone is complete when `uv run python -m pytest` in a fresh clone exercises a real PostgreSQL to DuckDB sync and the recovery and isolation checks pass. Start with the [worked example](user-sync.md). The [implementation contract](architecture.md) fixes interfaces so tasks can proceed independently.

| Task | Deliverable | Requires |
|---|---|---|
| [T001](../tasks/T001-postgres.md) | Docker lifecycle | None |
| [T002](../tasks/T002-fixtures.md) | Independent expected rows | None |
| [T003](../tasks/T003-duckdb.md) | First working replica | T001, T002 |
| [T005](../tasks/T005-drift.md) | Drift and no-op writes | T003 |
| [T006](../tasks/T006-values.md) | Value boundaries | T003 |
| [T007](../tasks/T007-retry.md) | Rollback and retry | T003 |
| [T008](../tasks/T008-isolation.md) | Docker failure paths | T001 |
| [T009](../tasks/T009-ci.md) | Fresh clone release check | T005, T006, T007, T008 |

Dispatch T001 and T002 first. Prioritize T003 as soon as both land. Run T008 alongside it. Split the three independent correctness checks across available hosts after T003. Record claims and results in issues per [task format](task-format.md). Only T009 closes this milestone.

## 2. Saved source hashes

**Accepted 2027-01-01:** T010, T011, [T012](https://github.com/snoe925/tollipon/pull/25) and [T013](https://github.com/snoe925/tollipon/pull/28) merged and [main CI](https://github.com/snoe925/tollipon/actions/runs/53184805012) green. Recovery proven with test-side faults around actual commits and reopened file state, not external process termination.

Follow the [decision](decisions/0001-one-way-replication.md) and [checkpoint contract](source-checkpoints.md). T010 and T011 can run in parallel. T012 must commit data and progress together from its first implementation. T013 proves recovery under failure.

| Task | Deliverable | Requires |
|---|---|---|
| [T010](../tasks/T010-checkpoint-store.md) | DuckDB checkpoint storage | T009 |
| [T011](../tasks/T011-postgres-ranges.md) | PostgreSQL source summaries | T009 |
| [T012](../tasks/T012-incremental-users.md) | Apply changed ranges atomically | T010, T011 |
| [T013](../tasks/T013-checkpoint-recovery.md) | Interrupted apply and restart | T012 |

## 3. Second source, independent audit and performance

**Accepted 2027-01-01:** [T017](https://github.com/snoe925/tollipon/pull/23) and [T004](https://github.com/snoe925/tollipon/pull/29) merged and verified on main. SQL Server 2022 Developer/pymssql native x86-64 full-scan reference passes actual opt-in acceptance (PR-reported tests). 2019 compatibility remains unverified on an actual 2019 server.

The optional [SQL Server 2022 / pymssql path](sqlserver.md) starts after T009, with its fixture and driver smoke test before full-scan replication. It does not block the PostgreSQL to DuckDB path. Add SQL Server summaries only after the first incremental path is safe to retry. Keep independent verification available on demand.

| Task | Deliverable | Requires |
|---|---|---|
| [T017](../tasks/T017-mssql-fixture.md) | SQL Server 2022 + pymssql optional fixture | T009 |
| [T004](../tasks/T004-sqlserver.md) | SQL Server to PostgreSQL full scan | T017 |
| [T014](../tasks/T014-sqlserver-ranges.md) | SQL Server source summaries | T004, T013 |
| [T015](../tasks/T015-audit.md) | Optional read-only audit | T013 |
| [T016](../tasks/T016-range-experiments.md) | Measure finer-grained discovery | T014, T015 |

[Issue #46](https://github.com/snoe925/tollipon/issues/46) groups the remaining three tasks in one review. Check [SQL Server snapshot acceptance](sqlserver.md#incremental-path), [audit and repair](source-checkpoints.md#audit-and-repair-in-python) and [the range comparison](range-experiments.md). Distinguish live SQL Server evidence from the default PostgreSQL transaction test.

Run real SQL Server 2019 compatibility acceptance after T004 before claiming 2019 support. Consider adaptive ranges or per-row metadata only after measuring the fixed-range design. Automated dispatch can wait until two runners reproduce the suite.

## 4. Table refresh policies

Start with [decision 0003](decisions/0003-refresh-policies.md) and the [Python example and timing contract](table-policies.md). The first batch delivers the policy API and in-memory planner. T020–T023 add controls, persistence, selective reads and a reproducible comparison.

The owner wants recent corrections checked within minutes, older data daily and history on a longer interval. Prove this first on PostgreSQL to DuckDB with a composite account key. Let Python callers choose their policy directly. Keep JSON exchange optional.

[Issue #32](https://github.com/snoe925/tollipon/issues/32) proposes an [inclusive history start](table-policies.md#limited-test-replicas) for test copies. T018–T023 cover both the default full seed and the limited alternative. Refresh intervals remain independent of this choice.

| Task | Deliverable | Requires |
|---|---|---|
| [T018](../tasks/T018-python-policies.md) | Native Python policy objects, optional history start and JSON exchange | None |
| [T019](../tasks/T019-refresh-planner.md) | Deterministic due dates, catch-up and budgets | T018 |
| [T020](../tasks/T020-account-history-fixture.md) | Independent data, expected rows and cost controls | T013 |
| [T021](../tasks/T021-selective-coverage.md) | Durable date coverage and safe restart | T013, T019 |
| [T022](../tasks/T022-date-refresh.md) | Read-only preview and real selective refresh | T020, T021 |
| [T023](../tasks/T023-freshness-evidence.md) | Recovery evidence and comparative measurements | T022 |
| [T024](../tasks/T024-insert-policy.md) | Insert-only tables and ID overlap | T023 |
| [T025](../tasks/T025-modified-policy.md) | Modification time with tied values and overlap | T023 |
| [T026](../tasks/T026-combined-discovery.md) | Combine signals under an explicit write policy | T024, T025 |
| [T027](../tasks/T027-seed-batches.md) | Seed batching, recovery and refresh crossover | T023 |

**Progress.** [Issue #36](https://github.com/snoe925/tollipon/issues/36) covers the fixture and coverage store. [Issue #38](https://github.com/snoe925/tollipon/issues/38) connects the date reader and measurements. After [T027](https://github.com/snoe925/tollipon/issues/40), the owner approved [issue #42](https://github.com/snoe925/tollipon/issues/42) for T024, including [tail overlap](insert-only.md) and the separate [update workload](freshness.md#measure-edits-across-dates). The owner approved [T025 and T026 together](https://github.com/snoe925/tollipon/issues/44) for old edits, backdated inserts and a recent-date safety check with [explicit upserts](change-discovery.md). Keep SQL Server separate. Follow the [claim process](task-format.md) and group related work for review and CI.
