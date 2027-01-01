---
id: T014
depends_on: [T004, T013]
capabilities: [uv, docker, compose, linux, amd64]
complexity: high
risk: medium
---

# SQL Server source summaries

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Adapt the SQL Server to PostgreSQL path to use saved source summaries. Compute SHA-256 in SQL Server on a consistent source view. Document the SQL Server encoding and version independently of PostgreSQL. Use a checkpoint table in the destination PostgreSQL transaction.

## Acceptance

- Repeat the range, replay and rollback cases with real engines. Check exact values using an independent reader. Never require PostgreSQL and SQL Server digests to agree.
- Include an update changing only trailing spaces, a same-length substitution and an empty-to-NULL change. Compare encoded bytes with explicit lengths when testing text.
- Demonstrate consistent payload reads under a concurrent mutation or clearly require and test a quiescent source mode. Keep this environment optional for the PostgreSQL to DuckDB suite.
