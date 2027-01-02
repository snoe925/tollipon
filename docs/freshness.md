# How much does checking fewer dates save?

Use the [public calls](table-policies.md#database-calls) for the fixed PostgreSQL to DuckDB mapping. This experiment uses the [account history control](history-controls.md) with seed 1729. Run from a checkout with Docker.

```sh
uv run python -m pytest tests/integration/test_refresh.py -q
uv run python -m tests.integration.freshness --scale 100 --repeats 3 > freshness.jsonl
```

The regression prints one scale-1 comparison in the test log. The optional command emits one JSON record per repeat, each using a fresh PostgreSQL 17 container and temporary files. It includes versions and full query plans. Scale controls the number of accounts per date. These small synthetic histories are useful for verifying results. Repeat with representative volumes before choosing a production policy.

## Reading the comparison

Each phase uses the same quiescent source for four paths, in order.

- **Full** reads every row and creates a fresh DuckDB table in bulk without progress or indexes.
- **Summaries** hashes all populated dates in PostgreSQL. This control measures summary discovery alone. It does no payload recovery.
- **Selected** seeds all eligible history once, then uses the example policy with its existing DuckDB file.
- **Limited** uses the same policy starting on December 3, 2026.

Elapsed milliseconds cover the operation, including destination work where applicable. The full control uses one bulk copy. The selective paths pay for one durable transaction per examined date. Expect substantial seed overhead. For a small table or a one-off copy, start with the full control.

After each timed operation the harness separately runs EXPLAIN ANALYZE with BUFFERS on its data queries, including bounds discovery and all payload batches. Logical blocks sum root shared hits and reads across statements. Repeated touches count repeatedly. These warm replays exclude schema validation, transaction setup and independent audit reads. They may use different plans from cached statements. Block counts do not measure physical disk reads or CPU. CPU is unavailable. Estimated field bytes use 20 per payload and up to 44 per summary, excluding protocol framing, date predicates and text formatting. Writes count rows submitted for upsert or bulk insert.

For discovery look for index scans on the composite key for minimum and maximum. For each selected date PostgreSQL hashes ordered records after applying the date predicate. Check scan nodes and rows removed by filters. An index or bitmap scan can avoid most old rows. PostgreSQL may still choose a sequential scan on a small table or a broad selection. Summaries cover all selected dates including empty days. Payload queries group up to 32 selected dates and omit unchanged dates. Both enforce the inclusive cutoff. PostgreSQL aggregates all framed bytes for one day, and Python buffers each payload batch. Very large days need a different unit.

## Interpreting stale rows

The harness independently compares typed destination rows to the known fixture after each phase. Missing eligible keys, stale values and excluded rows are separate counts. Coverage age and overdue deadlines measure checks, which can differ from actual staleness. A successful selective run can miss an old update until its next check.

At scale 1 the seed has 2,552 rows across 729 populated dates. The unchanged 15-minute run checks eight dates and transfers zero payload rows. Clustered edits share one payload date. Scattered edits leave two stale values in the unrestricted replica. A backdated insert remains missing. The limited replica excludes the earlier insert. After a 14-day gap the daily correction is visible. Replaying the 120-day-old date fixes that correction alone and leaves the separate missing insert outstanding. Choose a full comparison when immediate detection of every correction matters.

**Decision pending.** Review reads, elapsed time and acceptable omissions with the owner before adding insert or modification-time discovery. These results apply only to this PostgreSQL fixture.
