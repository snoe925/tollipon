# Saved source ranges

This is the design for incremental replication after the [full-scan baseline](user-sync.md). Each destination tracks what it has applied. A checkpoint says nothing about later edits to the replica.

**Scope of enumeration.** The current algorithm below requires complete enumeration for the active binding. The [proposed table policies](table-policies.md) select a subset before enumeration. Do not feed a filtered response into whole-table retirement. Only an explicitly examined and confirmed empty unit may retire its saved digest. Leave unvisited and failed units pending with their prior state.

## Identity and storage

Keep the metadata inside the destination database alongside the replicated table. For DuckDB all three live in the same file: the replica table, `tollipon.source_ranges` and a small `tollipon.target_bindings` registry. The registry persists the single active job and scope even when there are zero populated ranges. A checkpoint row has these logical fields.

| Field | Meaning |
|---|---|
| `job_id` | Stable identity of the source-to-replica binding, independent of credentials or host alias |
| `source_table`, `target_table` | Qualified names for this mapping |
| `scope_version` | Identity of the source instance, selected columns and types, filter, mapping, source encoding version and range scheme |
| `range_id` | Signed integer bucket for the primary key |
| `source_sha256` | 32 raw bytes computed by the source |
| `source_count` | Number of source rows represented by the digest |

Use a unique key on job, table pair and range ID. Store the scope version as a value and require an exact match for reuse. Keep a single active scope per job and table pair. On a binding or version change, invalidate the entire old set in one transaction before applying the new scope. A crash during rebootstrap must never reactivate old entries, even if the configuration changes back. Never key by table name alone.

Bind each managed target table (canonical schema and table within its own persistent DuckDB file; qualify SQL against the current catalog, never store the filename-derived catalog as durable identity) to one job at a time and serialize writers across the entire run, not just individual range commits. The binding contains the stable job ID, source table and scope version. Switching jobs or scope must durably invalidate every prior checkpoint for that target and establish the new binding before any new-scope payload commit; never keep dormant checkpoints to reuse later. An interruption after that committed transition but before any payload is valid (bootstrap remains incomplete). An interruption before the transition commits must not have applied any new-scope data. If the table is absent, create it and clear any surviving checkpoints for it together. If progress or the binding is missing, bootstrap from the source. Explicitly invalidate progress after a separate target restore, truncation or replacement. Missing or incompatible state must never count as a match. Store mutations join the caller's transaction; the store never commits independently.

## Range definition and hashing

For the first signed BIGINT key use `range_id = floor(id / 10000)`. Use exact integer or decimal arithmetic. For example, -1 belongs to range -1 and 0 belongs to range 0. Derive inclusive bounds in a wider type and clip to BIGINT before binding a range predicate. Only enumerate populated ranges and previously saved IDs. The sparse test key must never cause a walk through the gaps. Use the same predicates for the summary and payload queries, including any job filter.

Compute a summary **inside the source engine** for each populated range. Feed all projected columns, including the key, in fixed column order and numeric key order. Specify an unambiguous byte representation with null tags, lengths and row boundaries. Preserve trailing spaces, Unicode and empty strings. Avoid locale-dependent formatting. Version the encoding and test it with engine-specific vectors. For the initial PostgreSQL four-column fixture, freeze a simple encoding version documented with independently constructed bytes: signed 64-bit big-endian key, UTF-8 text with an explicit null/non-null tag and fixed-width byte length (not character length), one explicit boolean byte, and ordered row boundaries. An empty string must encode differently from NULL. Use exact integer arithmetic for bounds, including the signed extremes. Do not use JSON/text concatenation, delimiter-only encodings or implicit collation/locale-sensitive casts. Test vectors are not shared production encoder code. No destination digest is needed. A first implementation may aggregate framed bytes per range before hashing; report its bounded-row but potentially large-byte memory cost and fail rather than return a partial or truncated digest. Optimize after measurement.

## One run

1. Open one stable source snapshot for the summaries and subsequent payload reads. For PostgreSQL use a read-only repeatable-read transaction established before the first query. A source without a consistent view must use an explicitly quiescent input or fail. Do not combine a saved summary with rows fetched from a new snapshot.
2. Obtain a complete set of source summaries and the saved metadata for the active scope. Fail on incomplete enumeration. Compare the union of range IDs.
3. Apply the following rules in range order. For a populated range check the payload count and key bounds before committing. Bind values on write. Never update the source.

| Current source | Saved checkpoint | Action |
|---|---|---|
| Populated | Same scope, count and digest | Skip without fetching payload, scanning replica rows or rewriting metadata |
| Populated | Absent or different | Fetch the full source range, upsert its rows and replace its checkpoint in one destination transaction |
| Absent from complete results | Previously populated | Report the emptied range and retire only its checkpoint in a transaction. Preserve all destination rows |

4. On error, roll back the active destination transaction and stop. Earlier committed ranges remain valid. On retry take a fresh source snapshot and compare again. If commit acknowledgement was lost, read persisted progress before deciding what to repeat. A failed run can leave ranges at different source versions. There is no table-wide atomicity guarantee.

A partial deletion changes the range summary. Upsert the surviving rows and preserve extras. An empty source is a valid complete result. A disconnected query is not. A source-only change after snapshot creation belongs to the next run.

## Observable behavior

Expose `sync_user_ranges(source, target, *, job_id, source_id)` separately from `sync_users`. `source_id` is an explicit stable, non-secret operator-configured identity for the authoritative logical database, independent of host alias or credentials. Do not infer it from host, username, database name alone or a connection string, and do not silently reuse a prior scope if it is missing. Changing logical source must change this ID. Derive deterministic scope identity from source ID, selected table/types/filter/mapping, encoding version and range scheme; include the actual database/table identity needed to disambiguate databases on one cluster. Do not store credentials. Use a caller-owned idle source connection and a destination file path. Own the snapshot for this call and leave the source connection idle. Check that the fixed source and target schemas match the expected supported types, primary key and nullability before trusting any saved progress. Acquire exclusive destination writer ownership for the entire run before the source snapshot; reject or serialize concurrent calls for the same file, even from multiple threads/connections in one process. Hold ownership until both connections are cleaned up. Use DuckDB's file locking across processes plus a same-process per-file guard (canonical paths; disallow ambiguous hardlink aliases in this first implementation). External target writers remain an operator-managed invalidation boundary; do not claim protection against them. Return counts for `ranges_skipped`, `ranges_applied`, `ranges_emptied` and `rows_fetched`. Count payload rows crossing into the client separately from summary rows. A skip cannot establish how many target rows are unchanged or extra.

Reuse the [five user steps](user-sync.md) with a fresh destination. Independently reopen the file to check exact rows and checkpoint state. Instrument source fetches and destination writes, excluding the independent test queries.

| Step | Payload ranges | Skipped | Applied | Emptied | Rows fetched | Target rows |
|---|---|---:|---:|---:|---:|---:|
| Seed | -1, 0, 900719925474 | 0 | 3 | 0 | 4 | 4 |
| Replay | None | 3 | 0 | 0 | 0 | 4 |
| Update -7 and insert 9 | -1, 0 | 1 | 2 | 0 | 4 | 5 |
| Replay | None | 3 | 0 | 0 | 0 | 5 |
| Remove 42 at source | 0 | 2 | 1 | 0 | 2 | 5 |

Then remove -7 at the source. Expect two skips, one emptied range, zero payload rows and five target rows. Restore -7 and prove the missing range is fetched again.

## Independent audit and recovery

An optional read-only audit compares ordered typed rows by key. Report source-only, mismatched and destination-only keys. Never silently repair, update progress or propagate changes upstream. In tests, damage a destination value after a successful run. Normal replication skips the matching source range. Audit must find the mismatch. Explicitly invalidate that range and rerun to restore the source value. Extra rows remain until a separate operator decision.

Run the baseline and incremental paths on separate test files. If any other writer changes a managed table, including a baseline replay, treat the affected checkpoints as invalid before relying on them again.

## Audit and repair in Python

Use an idle psycopg connection and the existing DuckDB file. Pause competing writes if you want a stable comparison. The two engines have separate snapshots. A source change since the last sync can appear as a discrepancy.

```python
from tollipon.audit import audit_users, invalidate_user_keys
from tollipon.users import sync_user_ranges

report = audit_users(pg, path)
print(report.missing, report.mismatched, report.extra)
```

The audit uses a read-only PostgreSQL transaction and a read-only DuckDB connection. It merges ordered rows in pages and retains the discrepant keys. It ignores saved hashes. Text compares exactly, including trailing spaces, distinct Unicode sequences, empty values and NULL. The audit reads both tables in full and never runs during normal replication.

After reviewing the keys, use the active job and the same source identity as the original sync. This explicit step invalidates whole buckets in one transaction. It leaves the data in place until replay succeeds.

```python
affected = report.missing + report.mismatched
if affected:
    invalidate_user_keys(path, job_id="edge", keys=affected)
    sync_user_ranges(pg, path, job_id="edge", source_id="accounts-east")
    print(audit_users(pg, path))
```

If interrupted, repeat the sync. Extra rows remain for a separate operator decision. Use a fresh replica when you need to remove all old destination-only data.
