# One source, independent replicas

Tollipon should let a developer migrate a table or refresh downstream copies without installing a change feed on the source. The source is authoritative. A migration and an edge replica use the same one-way operation. Bidirectional synchronization and conflict resolution are outside the project scope.

Start with a PostgreSQL table and a local DuckDB file. Prove the values survive the trip, including NULL, Unicode and signed integer boundaries. Then reduce transfer by saving the source ranges each replica has applied. A second destination must bootstrap independently even if another replica is current.

Success on an unchanged incremental run means zero source data rows transferred and zero replica row writes. Measure the cost of reading the source separately. A failed run must be safe to retry. An operator can request an independent audit when exact destination contents matter.

See the [roadmap](roadmap.md) and [one-way replication decision](decisions/0001-one-way-replication.md).
