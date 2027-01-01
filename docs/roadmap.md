# One-way replication roadmap

**Implementation paused (2027-01-01):** T013 and T004 have merged at their independently approved heads; [combined main CI](https://github.com/snoe925/tollipon/actions/runs/53188847642) is green. No new work is authorized. T014, T015, T016 remain on hold until the owner explicitly resumes.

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

**Accepted 2027-01-01:** [T017](https://github.com/snoe925/tollipon/pull/23) and [T004](https://github.com/snoe925/tollipon/pull/29) merged and verified on main. SQL Server 2022 Developer/pymssql native x86-64 full-scan reference passes actual opt-in acceptance (PR-reported tests). 2019 compatibility remains unverified on an actual 2019 server; SQL Server hash work is paused.

The optional [SQL Server 2022 / pymssql path](sqlserver.md) starts after T009, with its fixture and driver smoke test before full-scan replication. It does not block the PostgreSQL to DuckDB path. Add SQL Server summaries only after the first incremental path is safe to retry. Keep independent verification available on demand.

| Task | Deliverable | Requires |
|---|---|---|
| [T017](../tasks/T017-mssql-fixture.md) | SQL Server 2022 + pymssql optional fixture | T009 |
| [T004](../tasks/T004-sqlserver.md) | SQL Server to PostgreSQL full scan | T017 |
| [T014](../tasks/T014-sqlserver-ranges.md) | SQL Server source summaries | T004, T013 |
| [T015](../tasks/T015-audit.md) | Optional read-only audit | T013 |
| [T016](../tasks/T016-range-experiments.md) | Measure finer-grained discovery | T014, T015 |

Run real SQL Server 2019 compatibility acceptance after T004 before claiming 2019 support. Consider adaptive ranges or per-row metadata only after measuring the fixed-range design. Automated dispatch can wait until two runners reproduce the suite.
