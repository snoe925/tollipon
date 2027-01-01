---
id: T012
depends_on: [T010, T011]
capabilities: [uv, docker]
complexity: medium
risk: medium
---

# Apply changed ranges atomically

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Implement `sync_user_ranges(source, target, *, job_id, source_id)` and its immutable result in `src/tollipon/users.py`. Wire the source reader and checkpoint store into one end-to-end run. Upsert source rows and replace progress in the same transaction per range. Preserve `sync_users` and its exact tests. Use the T010 and T011 reviewed interfaces rather than duplicating storage/encoding. Establish exclusive writer ownership for the whole run before opening the source snapshot, validate schemas and derive deterministic scope from explicit stable non-secret source ID and the fixed mapping/encoding/range definition. A changed binding is committed before payload applies; the interrupted transition must not resurrect old hashes. Never apply a summary from a different snapshot.

## Acceptance

- Reproduce every count in the checkpoint example with PostgreSQL and file-backed DuckDB, including emptying and restoring a range.
- Assert real fetches and writes. Unchanged replay performs no payload SELECT, target table scan, destination hashing, data writes or checkpoint rewrites.
- Verify a second fresh destination still bootstraps. Report summary rows, payload rows and writes alongside baseline counts. State that a source scan may remain.
- Fail the transaction on payload count or bounds mismatch or incomplete summary enumeration. Confirm no progress was saved for the failed range.
- Same job, different source_id must rebootstrap even if rows happen to match; switching back does not reuse stale progress. Unsupported source/target schema or non-idle caller source fails before trusting saved progress or mutating data; a missing target creates fresh state atomically.
- Prove two overlapping same-file calls cannot interleave progress (serialize or reject the contender), including path aliases; different replica files remain independent. Use the source snapshot only after writer ownership is acquired. Keep crash/commit-acknowledgment recovery tests beyond these basic atomicity checks for T013.
