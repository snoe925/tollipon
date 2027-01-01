# 0002 — SQL Server first driver and test version

**Status:** Accepted by project owner, 2027-01-01.

- First SQL Server client: `pymssql` (FreeTDS), not ODBC/pyodbc.
- First server: SQL Server **2022 (16.x)**, official Microsoft Linux Developer container. Use `mcr.microsoft.com/mssql/server:2022-latest` to discover the initial build; record the exact product version and image digest for reproducibility, and pin the selected digest in automated acceptance tests.
- Keep the syntax and logical behavior compatible with SQL Server 2019 where practical. A compatibility-level-150 test on 2022 is useful but does not replace a real 2019 acceptance run. Do not claim 2019 or deployment-specific support before verification.
- SQL Server remains an opt-in test target. The PostgreSQL → DuckDB default suite must continue to work without a SQL Server container, driver installation or EULA acceptance.
- The first SQL Server path is source → PostgreSQL, full scan and one-way. No CDC, triggers, source schema modifications, ODBC, or incremental hashing in that first path. [T014](../../tasks/T014-sqlserver-ranges.md) adds source-side SHA-256 after the first incremental path proves recovery.

See [SQL Server implementation plan](../sqlserver.md) for test expectations and source ownership. Microsoft supports the Linux server container on native Intel/AMD x86-64 Linux, not Rosetta/QEMU translation. Use a suitable x86-64 runner for acceptance; an ARM client may connect to a remote SQL Server, but that is a separate test.

References: [Microsoft container quickstart](https://learn.microsoft.com/en-us/sql/linux/install-upgrade/quickstart-install-docker?view=sql-server-ver16), [container support and licensing](https://learn.microsoft.com/sql/linux/sql-server-linux-docker-container-deployment?view=sql-server-ver16), [pymssql API](https://pymssql.readthedocs.io/en/stable/ref/pymssql.html), [PyPI releases and wheels](https://pypi.org/project/pymssql/).
