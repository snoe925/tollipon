---
id: T004
depends_on: [T017]
capabilities: [uv, linux, amd64, docker]
complexity: medium
risk: medium
---

# SQL Server to PostgreSQL full-scan baseline

Read the [SQL Server plan](../docs/sqlserver.md), [driver/version decision](../docs/decisions/0002-sqlserver-driver-and-version.md), and [architecture](../docs/architecture.md). T017 provides the opt-in SQL Server 2022 Developer/pymssql fixture; use it without ODBC.

Implement a thin, explicitly named SQL Server → PostgreSQL full-scan entry point. Use operation-owned fresh source and target connections so no caller transaction is committed or rolled back. The source has SELECT-only privileges, one ordered read of a quiescent fixture, no schema changes. Complete source reads before destination writes. Use the known typed mapping and one PostgreSQL target transaction, bound values, exact comparisons; preserve target-only rows. No generic adapter hierarchy or CDC.

## Acceptance

- Reuse all five [user cases](../docs/user-sync.md) on SQL Server `dbo.[user]` and PostgreSQL `public."user"`, verify exact logical counts and independently reopened target typed rows. Verify zero actual DML on replay and real rollback/retry after a write.
- Verify distinct NULL/empty, trailing-space-only and same-length text changes, signed BIGINT limits, BIT, Unicode/code-point preservation incl. supplementary characters and long NVARCHAR(MAX), and quotes. Use explicit byte lengths and bytes for independent SQL Server text checks. No collated equality for change detection.
- Source unchanged on success/failure; no partial destination writes if source read fails. Default PostgreSQL → DuckDB suite stays unchanged and works without the optional extra. Run the opt-in suite on native Linux x86-64 with exact server build/digest, Python and driver versions in PR evidence.

[T014](T014-sqlserver-ranges.md) adds native source summaries and atomic checkpoints after the first incremental path proves recovery. Do not claim SQL Server 2019 support until verified on a real 2019 server.
