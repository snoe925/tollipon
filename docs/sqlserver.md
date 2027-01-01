# SQL Server source plan

This implements the [driver/version decision](decisions/0002-sqlserver-driver-and-version.md). The goal is a small, independently testable source connector, not a database abstraction framework.

## Test environment and dependency

| Item | Initial choice |
|---|---|
| Server | Microsoft SQL Server 2022 Developer Linux image; capture exact 16.x product build and digest |
| Host | Native Linux x86-64, Docker, minimum 2 GB available for SQL Server (allocate more for concurrent services) |
| Driver | `pymssql` with FreeTDS; explicit UTF-8 client charset, versioned/locked wheel, finite login/query timeouts |
| Target | Existing PostgreSQL 17 disposable fixture and psycopg driver |
| First path | SQL Server → PostgreSQL full scan, no hashes |
| Test entry point | Proposed `uv run --extra mssql python -m pytest --run-mssql`; default suite remains unchanged |

Keep pymssql as an optional package extra and imports lazy so default collection works without it. Verify both Python 3.13 and 3.14 on x86-64 Linux; PyPI currently offers compatible wheels. Use pymssql to poll a successful `SELECT 1`; no separate mssql-tools, sqlcmd, or ODBC driver is required. Use existing Docker fixture lessons: unique container names, owner label verified before removal, ephemeral loopback port 1433, bounded image pull/start/readiness, redacted logs and guaranteed cleanup of owned resources. Generate strong transient administrator credentials, then create a dedicated test database and SELECT-only source login. Mutation fixtures use a separate privileged connection. Explicit operator acceptance of the SQL Server Developer EULA is required (environment `ACCEPT_EULA=Y`); never silently accept it from a default test. Fail clearly when explicitly opted in but unsupported or unavailable. Compose can be an optional standalone developer environment, not a prerequisite for automated acceptance.

Initial test database uses an explicitly selected supplementary-character-aware NVARCHAR collation, e.g. `Latin1_General_100_CI_AS_SC`, and 2022 default compatibility level 160. Repeat with level 150 as an early check; plan an actual 2019 run before claiming support. Never change database options or credentials on production systems.

## Full-scan contract (T004)

Keep a separate explicitly named SQL Server-to-PostgreSQL entry point that accepts fresh-connection factories/configuration rather than borrowing caller transactions. The sync run opens and owns a dedicated pymssql source connection and dedicated target psycopg connection; close only connections it opened. The source runs one ordered SELECT under committed-read semantics; use a dedicated SELECT-only principal (driver read-only intent is not an authorization boundary). Establish transaction mode explicitly; pymssql defaults to opening a transaction when autocommit is off. For this single-query baseline use a fresh autocommit read connection and a quiescent test source; do not claim a stable multi-query snapshot, use NOLOCK, or change source database settings. Never merge a caller's uncommitted data or roll back their connection. T014 owns transactional snapshots.

Map the worked-example schema:

| Field | SQL Server source | Canonical typed row | PostgreSQL target |
|---|---|---|---|
| id | BIGINT NOT NULL PRIMARY KEY | exact Python int | BIGINT PRIMARY KEY |
| email | NVARCHAR(MAX) NOT NULL | str | TEXT NOT NULL |
| display_name | NVARCHAR(MAX) NULL | str or None | TEXT NULL |
| active | BIT NOT NULL | bool (validate DB-API bool or exact 0/1) | BOOLEAN NOT NULL |

Use qualified `dbo.[user]` and target `public."user"` and explicit projected columns. Bind all values. No float conversion for integers, trimming, case folding, Unicode normalization, collated SQL equality for text change detection, or implicit type coercion. Reject null in non-null columns, unsupported driver values, malformed Unicode or unsupported text rather than silently substituting. Independent SQL Server text checks use both `DATALENGTH` and `CONVERT(varbinary(max), value)`; SQL Server string comparison pads trailing spaces and NVARCHAR lengths describe UTF-16 code units, not Unicode characters. Check raw wire/decoded strings against independent literals and source bytes. Do not use LEN for byte length.

Read both tables in numeric key order, compare exact typed tuples as the PostgreSQL-to-DuckDB baseline does, create the known target schema if absent, insert missing keys and update only changed rows, count but preserve target-only rows. One PostgreSQL destination transaction covers all writes and commit, one writer per destination table, reject incompatible target schema. Source reads complete before target mutation; an incomplete or failed source read cannot produce a partial copy. A failed target write rolls back, preserves the original exception and supports retry. No deletes from target by default; no source mutation; no cross-engine two-phase commit.

### Observable acceptance

Reuse the [five user steps](user-sync.md) with the same exact logical rows and counts, including destination-only id 42. Independently reconnect to PostgreSQL after each call and verify all typed rows. Prove zero actual DML on replay and verify a failed write rolls back/retries, not just counts. Add one separate source value case covering `NULL` versus empty, trailing space-only update, same-length substitution, signed BIGINT extremes, apostrophes/quotes, NFC/NFD, CJK and supplementary Unicode (e.g. emoji), and a long NVARCHAR(MAX) beyond 4,000 UTF-16 code units to catch truncation. Verify exact bytes and lengths independent of production conversion. SQL Server source remains unchanged by replication, including on target failure. If the driver cannot preserve a required value, fail with a specific regression and record the limitation; don't work around by dropping to ODBC or lossy conversion.

## Incremental path (T014, gated on T004 and T013)

Follow [saved source ranges](source-checkpoints.md). Hash only the source; never compare SQL Server digests with PostgreSQL digests or scan/hash unchanged replicas. Compute summaries and fetch changed ranges from the same source snapshot. For live sources use SQL Server transaction-level SNAPSHOT under a dedicated owned connection when `ALLOW_SNAPSHOT_ISOLATION` is enabled by the operator; RCSI is statement-level and insufficient across summary + payload queries. If an explicit stable snapshot is unavailable, fail or use a clearly declared/tested quiescent-source mode. No NOLOCK or automatic production ALTER DATABASE.

Candidate source encoding for review at T014: versioned, unambiguous binary row encoding with signed fixed-width key, explicit null tags and byte lengths, NVARCHAR raw UTF-16 bytes, and explicit BIT 0/1. Use native `HASHBYTES('SHA2_256', ...)` for row hashes and a deterministic ordered aggregate of fixed-size row digests per populated range. One candidate is a bounded, ordered aggregation of fixed-width hex row hashes (cast to MAX to avoid 8 KB truncation); measure cost and verify byte-for-byte independent golden vectors before choosing. Include key and all projected columns, preserve exact bytes, handle empty ranges, negative floor-divided ranges and BIGINT boundaries, ensure no accidental SQL 2022-only feature. A hash version is part of the saved scope identity. Destination PostgreSQL applies payload and checkpoint in one transaction, with failure/retry and concurrent mutation tests. No source-side tracking tables or triggers.

## Sources

- [SQL Server containers and supported architecture](https://learn.microsoft.com/sql/linux/sql-server-linux-docker-container-deployment?view=sql-server-ver16)
- [pymssql connect and transaction API](https://pymssql.readthedocs.io/en/stable/ref/pymssql.html) / [wheels](https://pypi.org/project/pymssql/)
- [SQL Server string comparisons](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/string-comparison-assignment?view=sql-server-ver16), [NVARCHAR](https://learn.microsoft.com/en-us/sql/t-sql/data-types/nchar-and-nvarchar-transact-sql?view=sql-server-ver16), [DATALENGTH](https://learn.microsoft.com/en-us/sql/t-sql/functions/datalength-transact-sql?view=sql-server-ver16)
- [Transaction isolation](https://learn.microsoft.com/en-us/sql/t-sql/statements/set-transaction-isolation-level-transact-sql?view=sql-server-ver16), [HASHBYTES](https://learn.microsoft.com/en-us/sql/t-sql/functions/hashbytes-transact-sql?view=sql-server-ver15), [compatibility levels](https://learn.microsoft.com/en-us/sql/t-sql/statements/alter-database-transact-sql-compatibility-level?view=sql-server-ver16)
