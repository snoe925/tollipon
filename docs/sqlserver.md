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
| Test entry point | `uv run --extra mssql python -m pytest --run-mssql`; default suite remains unchanged |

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

## Incremental path

Use fresh connection factories for a SELECT-only SQL Server login and an idle PostgreSQL connection with autocommit disabled. Both connections belong to the call. Use stable, non-secret identities and change `source_id` when switching logical sources.

```python
from tollipon.sqlserver_ranges import sync_sqlserver_user_ranges

result = sync_sqlserver_user_ranges(
    open_sqlserver, open_postgres, job_id="edge", source_id="accounts-east"
)
```

The source operator must enable `ALLOW_SNAPSHOT_ISOLATION` in advance. Replication checks the database setting and verifies an explicit SNAPSHOT transaction before reading schema, summaries and payload. RCSI alone cannot span multiple statements. Only the disposable acceptance fixture changes the option. Allow for SQL Server version store use during long runs.

### SQL Server encoding v1

Group by mathematical floor of signed BIGINT id divided by 10,000. Clip payload bounds at the signed limits. Each row begins with byte 01 and its signed eight-byte big-endian id. Then encode email and display name in order. NULL is a single 00 byte. A value is 01, the eight-byte big-endian DATALENGTH, then the original NVARCHAR UTF-16LE bytes including trailing spaces. Finish with BIT as a single 00 or 01 byte. No Unicode normalization or collation comparison is involved.

SQL Server hashes each frame with SHA2_256. In ascending numeric id order, concatenate the uppercase 64-character ASCII hex digests without separators using varchar(max), then hash that string with SHA2_256. A full bucket contributes at most 640,000 hex bytes. The result is local to this encoding. PostgreSQL never computes a matching hash. The summary query reports counts of rows, successful hashes and populated buckets. Only an explicit empty marker authorizes retirement of every checkpoint.

The PostgreSQL writer takes the baseline advisory lock before the snapshot and holds a relation lock on an existing destination. It binds the fixed mapping, encoding and width to the job, source identity, database name and target relation OID. A binding change forces a fresh copy. The whole run commits together, including `tollipon.sqlserver_binding` and `tollipon.sqlserver_ranges`. On failure retry with fresh connections. Empty ranges lose only their checkpoints. Existing rows survive source deletions. A full scan requires a separate target database. After external target edits or a restore, force a reseed with a new job identity before trusting skips.

### Live acceptance

After explicit license acceptance on a native Linux x86-64 runner with Docker and the environment setting above, run

```sh
uv run --locked --extra mssql python -m pytest --run-mssql tests/integration/test_sqlserver_ranges.py tests/integration/test_sqlserver_user_sync.py
```

For same-repository PRs, the optional CI job requires both an operator-set Actions variable `ACCEPT_EULA=Y` and the title marker `[mssql]` at workflow start. The default suite exercises a real PostgreSQL target with scripted SQL Server results. Live acceptance also checks the encoding against independent Python vectors, interleaves a committed edit and verifies rollback and retry. SQL Server 2019 remains unverified.

## Sources

- [SQL Server containers and supported architecture](https://learn.microsoft.com/sql/linux/sql-server-linux-docker-container-deployment?view=sql-server-ver16)
- [pymssql connect and transaction API](https://pymssql.readthedocs.io/en/stable/ref/pymssql.html) / [wheels](https://pypi.org/project/pymssql/)
- [SQL Server string comparisons](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/string-comparison-assignment?view=sql-server-ver16), [NVARCHAR](https://learn.microsoft.com/en-us/sql/t-sql/data-types/nchar-and-nvarchar-transact-sql?view=sql-server-ver16), [DATALENGTH](https://learn.microsoft.com/en-us/sql/t-sql/functions/datalength-transact-sql?view=sql-server-ver16)
- [Transaction isolation](https://learn.microsoft.com/en-us/sql/t-sql/statements/set-transaction-isolation-level-transact-sql?view=sql-server-ver16), [HASHBYTES](https://learn.microsoft.com/en-us/sql/t-sql/functions/hashbytes-transact-sql?view=sql-server-ver15), [compatibility levels](https://learn.microsoft.com/en-us/sql/t-sql/statements/alter-database-transact-sql-compatibility-level?view=sql-server-ver16)
