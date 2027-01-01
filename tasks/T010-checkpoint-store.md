---
id: T010
depends_on: [T009]
capabilities: [uv]
complexity: medium
risk: medium
---

# DuckDB checkpoint storage

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Implement the destination store in `src/tollipon/checkpoints.py` with focused tests using file-backed DuckDB. Provide schema initialization, durable active target binding (even with zero ranges), load, replacement, retirement and explicit invalidation by job, table and range. Expose a caller-controlled binding transition; invalidate previous target checkpoints completely before any new binding payload may commit. Use the caller's transaction for every mutation. Leave the full-scan function unchanged.

## Acceptance

- Reopen the file and round-trip a 32-byte digest, count and signed bucket ID.
- Isolate two replica files and two independent table mappings. No credentials in metadata.
- Roll back a replacement and observe the old checkpoint. Drop a target, recreate it and prove stale progress is cleared.
- Change scope A to B, commit the new binding and invalidate A, interrupt bootstrap, then switch back to A. No obsolete range may be skipped. Also prove rolling back a binding transition restores the prior binding and checkpoints without independently committing anything.
- Switch job A to B on the same canonical target table, then back to A; distinct unrelated target mappings remain intact. Test empty-source bindings and missing-binding recovery. Reject digest lengths other than 32 bytes and negative counts; malformed state fails closed.
