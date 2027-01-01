---
id: T014
depends_on: [T004, T013]
capabilities: [uv, docker, linux, amd64]
complexity: high
risk: medium
---

# SQL Server source summaries

Read the [SQL Server plan](../docs/sqlserver.md), [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md). Use the optional SQL Server 2022 and pymssql path; no ODBC or source tracking schema.

Adapt the SQL Server to PostgreSQL path to use saved source summaries. Compute SHA-256 in SQL Server on a consistent source view. Document the SQL Server encoding and version independently of PostgreSQL. Use a checkpoint table in the destination PostgreSQL transaction.

## Acceptance

- Repeat the range, replay and rollback cases with real engines. Check exact values using an independent reader. Never require PostgreSQL and SQL Server digests to agree.
- Include an update changing only trailing spaces, a same-length substitution and an empty-to-NULL change. Compare encoded bytes with explicit lengths when testing text.
- Demonstrate consistent summary and payload reads within a transaction-level SNAPSHOT under a dedicated owned connection (operator enabled ALLOW_SNAPSHOT_ISOLATION), or clearly require and test a quiescent source mode. RCSI alone is not a transaction-level snapshot. Never use NOLOCK or alter production database options. Keep this environment optional for the PostgreSQL to DuckDB suite.
