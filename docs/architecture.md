# First working sync

See the [executable acceptance criteria](user-sync.md) for values and counts. The first production entry point is Python. Keep Docker, seeding and expected results in tests.

- src/tollipon/users.py exports sync_users(source, target) and an immutable SyncResult(inserted, updated, unchanged, destination_only) of integer counts. Accept an open psycopg connection and a pathlib.Path. The caller owns the source connection. The function opens and closes DuckDB on every call.
- Read the stable source once in id order. Use a single destination writer and transaction. Create the target if absent. Compare complete ordered tuples by id in memory for this small baseline. Insert missing keys and update only changed rows with bound values. Report extra target keys by count and leave them untouched. Commit before returning. Roll back and propagate errors.
- Verification belongs to an independent reader in pytest. Compare exact typed values after reopening the file. Record reads separately from writes when benchmarking. This baseline reads every source row even on an unchanged run.
- Keep the fixed schema until a second table justifies generalization. Defer change feeds, hashing, live source consistency and resumable checkpoints. Safe retry here means restarting the small transaction.

Use a local Docker daemon for PostgreSQL and embedded DuckDB. Reserve Compose for the optional SQL Server work.
