# Tollipon

Tollipon is a project for one-way database migration and replication. The source owns the data. Each downstream replica keeps its own progress.

**Status** — Early design. The first [acceptance test](docs/user-sync.md) targets a full scan from PostgreSQL to DuckDB. Incremental replication and the SQL Server path are planned work.

## How incremental replication will work

1. Ask the source database for a SHA-256 digest and row count for each primary-key range.
2. Compare those summaries with the last source summaries applied to this replica.
3. Skip matching ranges. Fetch rows for new or changed ranges from the same source snapshot.
4. Commit each range and its source checkpoint together in the destination.

An unchanged run can still scan the source. It transfers summaries without transferring user rows or hashing the destination. A changed range can send some unchanged rows.

Tollipon leaves destination-only rows in place. Independent verification can report drift, including edits made directly to a replica. Changes never flow back to the source.

See the [design decision](docs/decisions/0001-one-way-replication.md), [checkpoint contract](docs/source-checkpoints.md) and [agent roadmap](docs/roadmap.md).

## Development

From a fresh clone with uv installed, run

```sh
uv run python -m pytest
```

The planned integration suite also requires a working local Docker command and access to first-run downloads. Pytest will manage PostgreSQL. DuckDB will run in the test process.

## The name

*Tollipon* combines the Latin verbs *tollere* (to lift) and *ponere* (to place). Lift rows from one database and set them down in another.

## License

MIT
