---
id: T004
depends_on: [T009]
capabilities: [uv, linux, amd64, docker, compose]
complexity: medium
risk: medium
---

# SQL Server to PostgreSQL full-scan baseline

Read [the architecture](../docs/architecture.md) and [roadmap](../docs/roadmap.md).

Add SQL Server Developer under an optional Compose profile and implement SQL Server to PostgreSQL. Document license acceptance by the operator and readiness checks. Reuse the [user cases](../docs/user-sync.md) with `[user]`, BIGINT, NVARCHAR and BIT on SQL Server. Verify all cases on native x86-64 Linux and rerun the original path with the profile disabled.

## Acceptance

Compare exact typed rows independently after reopening the destination. Include two values differing only by a trailing space and two same-length strings with different contents. Check both byte length and bytes if comparing text in SQL Server. Plain text equality alone is insufficient.

Keep this baseline one-way. Preserve destination-only rows. [T014](T014-sqlserver-ranges.md) adds native source summaries and atomic checkpoints after the PostgreSQL to DuckDB path proves recovery.
