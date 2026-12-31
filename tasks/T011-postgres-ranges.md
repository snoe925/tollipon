---
id: T011
depends_on: [T009]
capabilities: [uv, docker]
complexity: medium
risk: medium
---

# PostgreSQL source summaries

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Implement a PostgreSQL reader for the four-column user table. Compute ordered SHA-256 summaries in SQL and expose a separate bound range fetch. Document the byte format, scope version and SQL alongside the code. Use the existing PostgreSQL fixture. Keep the reference encoder in tests only.

## Acceptance

- Return just range ID, digest and count for populated ranges. Compare against independently encoded test vectors. Match across insertion orders.
- Exercise -10001, -10000, -1, 0, 9999, 10000, both BIGINT limits and the sparse user ID. Check exact range membership and indexed key bounds.
- Distinguish NULL, empty, trailing spaces, Unicode, column boundaries, key changes and boolean changes. Each mutation affects only its own range.
- With two connections, commit a change after summarizing. Fetch the original rows in the same snapshot and see the update on the next run.
