# First milestone

A fresh clone runs `uv run python -m pytest` and exercises a real PostgreSQL to DuckDB sync. Start with the [worked example](user-sync.md). The [implementation contract](architecture.md) fixes interfaces so tasks can proceed independently.

| Task | Deliverable | Requires |
|---|---|---|
| [T001](../tasks/T001-postgres.md) | Docker lifecycle | Ready |
| [T002](../tasks/T002-fixtures.md) | Independent expected rows | Ready |
| [T003](../tasks/T003-duckdb.md) | First working replica | T001, T002 |
| [T005](../tasks/T005-drift.md) | Drift and no-op writes | T003 |
| [T006](../tasks/T006-values.md) | Value boundaries | T003 |
| [T007](../tasks/T007-retry.md) | Rollback and retry | T003 |
| [T008](../tasks/T008-isolation.md) | Docker failure paths | T001 |
| [T009](../tasks/T009-ci.md) | Fresh clone release check | T005, T006, T007, T008 |

Dispatch T001 and T002 first. Prioritize T003 as soon as both land. Run T008 alongside it. Split the three independent correctness checks across available hosts after T003. Record claims and results in issues per [task format](task-format.md). Only T009 closes this milestone.

## Later milestones

- [T004](../tasks/T004-sqlserver.md) ports the same cases to SQL Server on Linux after T009.
- Measure full scan costs before adding SHA-256 vectors and key-range comparisons. Compare optimized results against the exact row tests.
- Automate scheduling after two runners reproduce the suite.
