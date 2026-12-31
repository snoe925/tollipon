---
id: T003
depends_on: [T001, T002]
capabilities: [docker, compose, duckdb]
complexity: medium
risk: medium
---

# T003 duckdb

Read [the architecture](../docs/architecture.md) and [roadmap](../docs/roadmap.md).

Implement the PostgreSQL to DuckDB path in docs/architecture.md using the approved project runtime. Add one documented integration command. Verify exact persisted rows after reopening, zero repeat writes, one insert and one update on mutation, and reported drift without deletion. Inject failure before commit and verify rollback and successful retry.
