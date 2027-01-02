# How much does a changed range cost?

Keep the existing full scan and 10,000-key incremental path. A smaller fixed width is worth timing for scattered edits. Per-row fingerprints add substantial traffic on idle runs, and the current evidence does not justify storing or maintaining a tree of hashes.

## Reproduce

With Docker available, run the following command or use the `[ranges]` marker on a PR at workflow start.

```sh
uv run --locked python -m tests.integration.range_experiments --repeats 3
```

Each repetition gets fresh PostgreSQL 17 and two separate DuckDB files. The 2,051 keys include negative and positive ids, both signed extremes and a key above 2^53. Sixteen groups have 128 keys spaced 73 apart. Every 32nd row has a 16,386-byte UTF-8 display name. After seeding, replay without edits, toggle eight flags sampled with seed 1729, toggle eight adjacent rows in one group, then toggle every row. Earlier edits persist between phases.

The two real sync calls alternate order. Each JSON line includes elapsed milliseconds for each call, logical field bytes, summary and payload counts, user row writes, persisted metadata bytes and source buffer accesses. The script reopens each replica read-only and checks every value against the independent input model. It checks observed writes or range counts and payload counts before reporting. The exact checks, setup, mutations and separate EXPLAIN runs are outside the timers.

- Source work sums root shared hits and reads from EXPLAIN ANALYZE BUFFERS for the same data queries on a quiescent warm source. These count repeated accesses, exclude catalog validation and do not measure physical I/O or unique pages.
- Logical payload counts eight bytes per id, one per flag and actual UTF-8 text lengths. Each populated bucket adds 56 bytes for its id, count, SHA-256 and completeness count. Metadata sums stored scalar widths including repeated identities and the binding. These figures exclude protocol, indexes, file overhead and compression.
- The full path writes inserts and differences. The fixed path upserts every row in changed buckets. Both read the source even on an idle replay. Timing depends on local Docker, caching, target commits and the host.

## Logical transfer per run in bytes

These deterministic fixture totals include summary and payload fields. Only the first two columns run sync code. The last two regroup the same keys in memory. The optimistic row estimate uses an eight-byte id plus 32-byte digest per source row. Neither estimate prices SQL CPU, requests, commits or maintenance.

| Phase | Full scan | Width 10,000 | Estimated width 1,000 | Estimated per row |
|---|---:|---:|---:|---:|
| Unchanged | 1,138,056 | 1,064 | 9,128 | 82,040 |
| Random | 1,138,056 | 421,768 | 45,844 | 82,328 |
| Clustered | 1,138,056 | 71,079 | 26,487 | 98,699 |
| Seed or bulk | 1,138,056 | 1,139,120 | 1,147,184 | 1,220,096 |

Eight random edits touch six populated ranges and trigger 768 upserts. Eight clustered edits trigger 128. Width 1,000 would fetch 110 and 28 rows respectively, while raising the number of summaries from 19 to 163 every run. Test that trade-off on representative edit patterns and network latency before changing defaults. See [issue #46](https://github.com/snoe925/tollipon/issues/46) and its linked PR for runner evidence.

## Range comparison in other projects

[Datafold data-diff](https://data-diff.readthedocs.io/en/latest/technical-explanation.html) and [Reladiff](https://reladiff.readthedocs.io/en/latest/technical-explanation.html) compare checksums of corresponding key intervals in two live databases. They subdivide differing intervals and retrieve small segments for exact comparison. Tollipon compares one source snapshot to that replica's saved source summaries. Splitting a changed interval would need prior child summaries or a fresh baseline for its children. An unchanged source digest cannot detect target edits. Use the separate [read-only audit](source-checkpoints.md#audit-and-repair-in-python) for that.
