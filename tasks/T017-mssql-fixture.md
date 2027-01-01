---
id: T017
depends_on: [T009]
capabilities: [uv, linux, amd64, docker]
complexity: medium
risk: medium
---

# SQL Server 2022 and pymssql test fixture

Read the [SQL Server plan](../docs/sqlserver.md) and [driver/version decision](../docs/decisions/0002-sqlserver-driver-and-version.md). Do not begin until T009 establishes the original baseline.

Own optional pymssql dependency/lock entries and opt-in SQL Server fixture, test selection and smoke test. Use the official SQL Server 2022 Developer image on native x86-64 Linux. Capture/pin actual image digest and product version. Require explicit operator EULA acceptance; use a unique disposable container, verified ownership and ephemeral loopback port. Start readiness with the pymssql driver itself, not sqlcmd or ODBC. Create a disposable test database with a supplementary-character-aware collation; use separate admin fixture and SELECT-only replication login. Close connections and clean up only owned resources. Bounded start/login/query deadlines, redacted logs, cleanup on failure. Keep driver import lazy.

## Acceptance

- Default `uv run python -m pytest` works without SQL Server or pymssql, with no license prompt or SQL Server startup.
- Proposed opt-in command `uv run --extra mssql python -m pytest --run-mssql` verifies actual server 16.x build and real `SELECT 1`, both Python 3.13 and 3.14; fails clearly if explicitly requested but unsupported/unavailable, or EULA not accepted. Record the pinned digest, driver/FreeTDS version, platform and exact tests.
- A separate synthetic mutation connection can set up rows; the replication principal cannot perform writes. Verify exact UTF-8/Unicode round-trip via NVARCHAR and BIT/BIGINT driver behavior. Exercise both success cleanup and startup failure cleanup without touching other runs.
- No SQL Server → PostgreSQL replication implementation; T004 owns it. No ODBC, production credentials, environment-wide cleanup or source hashing.
