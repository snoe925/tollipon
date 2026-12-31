---
id: T015
depends_on: [T013]
capabilities: [uv, docker]
complexity: medium
risk: low
---

# Optional read-only audit

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Add a separately invoked audit for PostgreSQL to DuckDB. Compare typed rows by primary key using read-only connections. Report missing, mismatched and extra keys separately. Keep this out of routine replication.

## Acceptance

- Independently alter, remove and insert target rows. An unchanged source run still skips all ranges. The audit finds all three discrepancies.
- Prove the audit changes neither data nor metadata. Invalidate affected ranges explicitly and replay. Missing and mismatched values are restored, extra rows remain.
- Repeat on a clean replica and show zero discrepancies. Document the repair procedure.
