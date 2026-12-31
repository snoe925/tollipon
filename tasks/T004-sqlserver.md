---
id: T004
depends_on: [T003]
capabilities: [linux, amd64, docker, compose]
complexity: medium
risk: medium
---

# T004 sqlserver

Read [the architecture](../docs/architecture.md) and [roadmap](../docs/roadmap.md).

Add SQL Server Developer under an optional Compose profile and implement SQL Server to PostgreSQL. Document license acceptance by the operator and readiness checks. Reuse T003 cases with BIGINT and NVARCHAR source values. Verify all cases on native x86-64 Linux and rerun the original path with the profile disabled.
