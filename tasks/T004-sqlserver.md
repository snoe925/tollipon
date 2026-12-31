---
id: T004
depends_on: [T009]
capabilities: [linux, amd64, docker, compose]
complexity: medium
risk: medium
---

# T004 sqlserver

Read [the architecture](../docs/architecture.md) and [roadmap](../docs/roadmap.md).

Add SQL Server Developer under an optional Compose profile and implement SQL Server to PostgreSQL. Document license acceptance by the operator and readiness checks. Reuse the [user cases](../docs/user-sync.md) with [user], BIGINT, NVARCHAR and BIT on SQL Server. Verify all cases on native x86-64 Linux and rerun the original path with the profile disabled.
