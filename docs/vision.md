# Tollipon

Make database migrations and downstream replicas independently verifiable. A developer should be able to reproduce a discrepancy on a small dataset without access to the original host.

The first demonstration copies a keyed table from PostgreSQL to a local DuckDB file. The second repeats the experiment from SQL Server on Linux to PostgreSQL. Both operate on a stable source during each run.

Success means the destination matches the supported source projection, a repeat run writes zero rows, and an interrupted run can be retried safely. Defer live consistency, bidirectional writes and automatic schema migration.
