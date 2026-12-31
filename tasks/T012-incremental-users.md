---
id: T012
depends_on: [T010, T011]
capabilities: [uv, docker]
complexity: medium
risk: medium
---

# Apply changed ranges atomically

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Implement `sync_user_ranges` and its immutable result in `src/tollipon/users.py`. Wire the source reader and checkpoint store into one end-to-end run. Upsert source rows and replace progress in the same transaction per range. Preserve `sync_users` and its exact tests.

## Acceptance

- Reproduce every count in the checkpoint example with PostgreSQL and file-backed DuckDB, including emptying and restoring a range.
- Assert real fetches and writes. Unchanged replay performs no payload SELECT, target table scan, destination hashing, data writes or checkpoint rewrites.
- Verify a second fresh destination still bootstraps. Report summary rows, payload rows and writes alongside baseline counts. State that a source scan may remain.
- Fail the transaction on payload count or bounds mismatch. Confirm no progress was saved for the failed range.
