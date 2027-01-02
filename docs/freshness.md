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

## Measure when a selective refresh becomes faster

Run the [crossover sweep](../tests/integration/crossover.py) on a Docker host. The second command narrows the range and increases repeats.

```sh
uv run --locked python -m tests.integration.crossover
uv run --locked python -m tests.integration.crossover --scales 8 12 16 20 24 --repeats 9
```

Include `[benchmark]` in a new PR title to run the default sweep once in a separate CI job. Regular pytest only runs small regression tests.

Each scale uses a fresh PostgreSQL 17 container and the same 730-day distribution. The defaults range from 2,552 to 548,458 rows. The two fresh seeds use one and 32 dates per commit, respectively. Both replicas must match the fixture and each other’s date metadata. Seed elapsed times are single observations in fixed order, so the second may benefit from warmer caches. The date commit count excludes binding preparation.

After one discarded warm-up pair, the harness alternates which operation runs first for five timed pairs. It compares a new full bulk copy against an unchanged eight-date refresh with persisted checkpoints. Each replica is verified outside timing. The JSON lines include elapsed milliseconds per pair, logical blocks from separate warm EXPLAIN runs, seed costs, and the number of pairs won by refresh. These elapsed times exclude the initial seeding cost. For a short-lived replica, include that cost when evaluating the overall savings.

The final record brackets the last size where full copy wins or ties on median time and the next tested size where refresh wins and keeps winning. If one endpoint is missing, the output reports only the measured bound. Check individual pairs for noise and repeat near that interval. A different date distribution, network, storage or change rate can shift the result.

## Measure edits across dates

Run `uv run --locked python -m tests.integration.update_load --scale 100 --repeats 3` or put `[updates]` in a new PR title. This measures the mutable AccountHistory mapping. Insert-only event replication deliberately preserves prior amounts.

Each repeat starts with a fresh PostgreSQL container, 730 dates and two seeded DuckDB files. At scale 100 the fixture has 110,858 rows. Five successive phases increment amounts by one cent for today's rows, the last eight dates, one recurring account on every populated date, even IDs, and finally all rows. Changes accumulate. Each phase advances the supplied clock by 15 minutes on the same UTC day.

The harness rotates execution order across repeats. It compares a new full bulk copy, checking all 730 dates every time, and checking eight recent dates. The full copy has no indexes or checkpoint work. Both refresh policies compare saved source hashes and upsert every surviving row of each changed date they examine. Complete date checks incur 730 commits, even when only one date changes. Counts of stale rows include earlier unresolved corrections. A separate exact comparison verifies destination rows and expected omissions outside the timed section.

The JSON output gives per-repeat and median elapsed milliseconds, data-query logical blocks from separate warm plan replays, rows written and stale rows. For scattered updates compare changed rows with rows written. A low elapsed time paired with many stale rows is useful only if that delay is acceptable.
