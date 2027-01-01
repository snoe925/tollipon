# Replication architecture

The [one-way decision](decisions/0001-one-way-replication.md) applies to every stage. The source connection is read-only during replication. All replica data and checkpoint writes go to the destination. Test fixtures own setup and source mutations.

## First milestone — exact full scan

Keep the [user acceptance test](user-sync.md) small. In `src/tollipon/users.py`, expose `sync_users(source, target)` and immutable `SyncResult(inserted, updated, unchanged, destination_only)` with integer counts. The caller owns the open psycopg connection and must present it idle (no active transaction). Reject a non-idle source before issuing SQL or touching the destination; never commit or roll back caller-owned work or replicate uncommitted changes. The function owns only the transaction it opens for the source scan and restores any connection settings it changes. The function owns the DuckDB connection to a `pathlib.Path`.

For this baseline read both tables in numeric key order, compare complete typed tuples in memory and count destination-only keys. Create the target if absent. Use bound values to insert missing keys and update only changed rows. Preserve extras. Use one writer and one transaction for the entire table. Roll back and propagate errors. Close DuckDB on every path.

Pytest manages a local Docker PostgreSQL instance and independently reopens the DuckDB file. Compare exact expected rows after every call. This path needs no metadata. Keep it available as a reference when the optimized path arrives.

## Second milestone — saved source ranges

Use a separate incremental entry point and result. The [checkpoint contract](source-checkpoints.md) defines the data flow and failure cases.

| Component | Responsibility |
|---|---|
| Source reader | Provide a consistent view, ordered range summaries and rows for selected ranges. |
| Planner | Match each summary to the destination's committed source checkpoint. Schedule new, changed and newly empty ranges. |
| Destination writer | Apply one range and its checkpoint atomically. Serialize writers for the replica. |
| Audit | On request, compare typed rows independently and report discrepancies without changing data or progress. |

The incremental path may upsert every source row in a changed range. It does not scan the destination table for comparison or compute destination hashes. Report range and transfer counts. Exact drift counts require a separate audit.

## Deployment

Start with PostgreSQL to embedded DuckDB. Keep the checkpoint table in the same DuckDB file as the replica. Later use the same transaction boundary in PostgreSQL for a SQL Server source. The optional [SQL Server source plan](sqlserver.md) selects SQL Server 2022 Developer and pymssql, with a dedicated read connection and PostgreSQL target. Keep the default PostgreSQL-to-DuckDB suite independent; optional Compose is for manual developer setup only.
