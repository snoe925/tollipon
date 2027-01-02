# Tollipon

Tollipon is a project for one-way database migration and replication. The source owns the data. Each downstream replica keeps its own progress.

**Status** — The fixed [user example](docs/user-sync.md) supports a full scan and incremental copying with saved PostgreSQL source hashes into DuckDB. From a fresh clone, `uv run python -m pytest` starts disposable Docker PostgreSQL and checks replication, recovery, isolation and value boundaries. An optional SQL Server 2022 Developer to PostgreSQL full scan uses pymssql behind `--run-mssql`.

## How incremental replication works

Use separate DuckDB files for the full-scan and incremental examples. `sync_users` raises `ManagedDestinationError` before writing to a file with range or date metadata.

1. Ask the source database for a SHA-256 digest and row count for each primary-key range.
2. Compare those summaries with the last source summaries applied to this replica.
3. Skip matching ranges. Fetch rows for new or changed ranges from the same source snapshot.
4. Commit each range and its source checkpoint together in the destination.

An unchanged run can still scan the source. It transfers summaries without transferring user rows or hashing the destination. A changed range can send some unchanged rows.

Tollipon leaves destination-only rows in place. Direct edits to a replica can escape source-only checks. An [independent audit](tasks/T015-audit.md) is planned. Changes never flow back to the source.

See the [design decision](docs/decisions/0001-one-way-replication.md), [checkpoint contract](docs/source-checkpoints.md) and [agent roadmap](docs/roadmap.md).

## Refresh account history in Python

Define a table's date tiers directly in Python. Run the [account history example](examples/account_history.py) to simulate which dates are due on a 730-day table, including a daily budget for older corrections.

```sh
uv run python examples/account_history.py
```

The [policy and planner](docs/table-policies.md) take immutable Python values and a supplied clock. JSON exchange is optional. The example simulates successful checks in memory and requires no Docker. The [account-history controls and DuckDB store](docs/history-controls.md) are available for testing. Use [preview_table and sync_table](docs/table-policies.md#database-calls) for the fixed PostgreSQL account-history mapping. The [measurement guide](docs/freshness.md) explains how to compare reads and missed corrections.

For larger initial copies, [group up to 32 dates per commit](docs/table-policies.md#group-commits-during-the-initial-copy) with `seed_batch_days=32`. Run the [optional benchmark](docs/freshness.md#measure-when-a-selective-refresh-becomes-faster) to compare full copies and selective refreshes at several table sizes.

## Copy append-only events

Use [InsertsOnly](docs/insert-only.md) for PostgreSQL LedgerEvent rows keyed by an increasing BIGINT. Each DuckDB replica saves its source maximum. A configurable overlap can catch late commits close to that maximum. Existing rows keep their values. For mutable tables, see the [update benchmark](docs/freshness.md#measure-edits-across-dates).

## Find scattered corrections

Use [ByModified or Combined](docs/change-discovery.md) for the PostgreSQL AccountChange mapping. Timestamp discovery can locate old edits without checking every date. The combined option adds increasing IDs and recent date checks, then upserts each matching composite key once. A stale timestamp outside both safety checks can still be missed.

## Development

### Prerequisites

- [uv](https://docs.astral.sh/uv/)
- Python 3.13 or 3.14
- A working local `docker` command and daemon
- Network access for the first dependency install and the PostgreSQL image pull (`postgres:17-bookworm`)

### Fresh clone

```sh
git clone https://github.com/snoe925/tollipon.git
cd tollipon
uv run python -m pytest
```

The default command is `uv run python -m pytest`. After clone and uv setup, that is the only project command required. It collects the integration suite, including `tests/integration/test_user_sync.py::test_user_sync`. Pytest starts PostgreSQL in Docker. DuckDB runs in the test process. No Compose file, credentials, environment file, separate sync step or marker selection is required.

The repository pins Python 3.13 in `.python-version`. To run the same command on Python 3.14:

```sh
UV_PYTHON=3.14 uv run python -m pytest
```

CI also keeps locked install and lint as separate checks:

```sh
uv sync --locked --all-groups
uv run ruff check
```

### Missing Docker

The default suite fails when `docker` is missing from `PATH` or the daemon is unavailable.

When the `docker` command is absent, fixture setup reports:

```text
Docker is required for PostgreSQL integration tests; install Docker and ensure the docker command is on PATH.
```

When the command is present but the daemon cannot be reached, fixture setup reports:

```text
Docker is installed but the daemon is unavailable. Start Docker and retry.
```

Install Docker, confirm `docker version` succeeds, and rerun `uv run python -m pytest`. Isolation checks that invoke `docker` directly can also fail with `FileNotFoundError` for the missing executable. Cleanup after a missing-Docker setup failure can wrap the fixture error in an `ExceptionGroup`.

A fast subset that does not start PostgreSQL still runs without Docker:

```sh
uv run python -m pytest -m "not integration"
```

### Optional SQL Server fixture

The default command does not install pymssql, accept the SQL Server license, or start SQL Server. Optional tests are deselected unless `--run-mssql` is passed. Real SQL Server tests are also marked `integration`, so `uv run python -m pytest -m "not integration"` never starts SQL Server.

On native Linux x86-64 with Docker, after accepting the SQL Server Developer EULA:

```sh
ACCEPT_EULA=Y uv run --extra mssql python -m pytest --run-mssql
```

That command starts a disposable SQL Server 2022 container with a pinned image digest, waits with pymssql `SELECT 1`, and checks Unicode `NVARCHAR`, `BIT`/`BIGINT` driver values, and a SELECT-only replication login. The same opt-in command also runs the SQL Server to PostgreSQL full-scan baseline. See [T017](tasks/T017-mssql-fixture.md), [T004](tasks/T004-sqlserver.md) and the [SQL Server plan](docs/sqlserver.md).

### Planned work

- [Account history](docs/roadmap.md#4-table-refresh-policies) owner review of selective reads and delayed corrections
- [T014](tasks/T014-sqlserver-ranges.md): SQL Server source summaries
- Later audit and range experiments

## The name

*Tollipon* combines the Latin verbs *tollere* (to lift) and *ponere* (to place). Lift rows from one database and set them down in another.

## License

MIT
