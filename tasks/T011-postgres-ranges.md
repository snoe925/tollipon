---
id: T011
depends_on: [T009]
capabilities: [uv, docker]
complexity: medium
risk: medium
---

# PostgreSQL source summaries

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Implement a PostgreSQL reader for the four-column user table. Compute ordered SHA-256 summaries in SQL and expose a separate bound range fetch. Document the byte format, scope version and SQL alongside the code. Use the existing PostgreSQL fixture. Keep the reference encoder in tests only. Establish a read-only repeatable-read snapshot on an idle caller-owned connection (or provide a reader context that establishes and owns it); reject non-idle connections before issuing SQL. Summaries and payload queries must share that exact snapshot, with source ownership/settings restored on success and error. Never return fabricated empty results on a failed summary query. Document the per-range aggregate memory limits rather than silently truncating.

## Acceptance

- Return just range ID, raw 32-byte digest and count for populated ranges, never row payload; prove summary is computed inside PostgreSQL. Compare against independently encoded test vectors including explicit byte lengths, signed key binary representation and null markers. Match across insertion orders. Empty input is a valid complete summary set; query failure is not.
- Exercise -10001, -10000, -1, 0, 9999, 10000, both BIGINT limits and the sparse user ID. Check exact range membership and indexed key bounds.
- Distinguish NULL, empty, trailing spaces, Unicode, column boundaries, key changes and boolean changes. Each mutation affects only its own range.
- With two connections, commit a change after summarizing. Fetch the original rows in the same snapshot and see the update on the next run. Verify failure leaves the caller connection idle and settings restored, and non-idle caller work is not discarded.
