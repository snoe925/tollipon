---
id: T016
depends_on: [T014, T015]
capabilities: [uv, docker]
complexity: medium
risk: low
---

# Measure finer-grained discovery

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Write a benchmark and recommendation before adopting per-row hashes or adaptive splitting. Review Datafold data-diff and reladiff for relevant range strategies. Record source links and distinguish comparing two databases from comparing a source to saved progress. Use a reproducible synthetic workload.

## Acceptance

- Compare full scan and fixed ranges on unchanged, sparse random, clustered and bulk updates. Include a sparse key space and large text rows.
- Measure source work, summaries, payload bytes, target writes, metadata size and elapsed time. Verify exact results after each scenario.
- Estimate the trade-off for smaller ranges or row fingerprints. Recommend retaining the baseline if the evidence does not support another layer. Do not change runtime defaults in this task.
