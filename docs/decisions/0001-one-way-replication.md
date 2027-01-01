# ADR 0001 — One-way replication with saved source hashes

**Accepted design.** Implementation is staged in the [roadmap](../roadmap.md).

## Context

Tollipon serves migrations and downstream replicas. The source decides what each replicated key should contain. Recomputing fingerprints on every destination adds work and couples comparison to how different engines encode values.

## Decision

Each destination saves the last successfully applied source SHA-256 digest and count for each job, table and key range. Routine change detection compares the current source summary to this saved summary. A destination transaction commits rows and progress together.

Use source-native deterministic encodings. PostgreSQL and SQL Server never need to produce the same digest. The value mapping must still preserve the agreed data semantics. Check those semantics by comparing typed rows independently in tests and on explicit audit.

## Consequences

- Multiple replicas can progress or retry independently. No reverse writes, merge rules or conflict resolution.
- Range checkpoints bound metadata size. A single changed row can cause its whole range to be fetched. Start here and measure before adding per-row metadata.
- A checkpoint records which source rows were last applied as a range. Local edits, lost rows and independently restored destination data can go unnoticed. Use an audit and invalidate affected checkpoints before replaying from the source.
- A source deletion never authorizes a destination delete. A retained row can appear as drift even after a successful apply.
- Computing fresh summaries can still read the whole source. Avoiding that work is a separate optimization.

The [checkpoint specification](../source-checkpoints.md) defines recovery and scope.
