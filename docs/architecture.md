# Proposed POC architecture

A source adapter reads a stable table ordered by integer primary key. A destination adapter reads the same logical projection. A comparator emits inserts, updates and destination-only keys. A writer applies inserts and updates in a transaction. The verifier reopens the destination and independently compares ordered values.

Start with signed 64-bit id and nullable Unicode text payload. Preserve whitespace, case, empty strings and NULL. Restrict fixtures to Unicode scalar values excluding NUL. Compare text exactly. Report destination-only keys as drift and leave them untouched. An exact match requires zero drift.

Use a full scan as a measurable baseline. Later compare range fingerprints against this oracle. Define canonical bytes and shared test vectors before introducing cross-engine hashing.

Docker Compose runs PostgreSQL and an optional SQL Server Developer service. Run DuckDB embedded in the test process with a unique file per run. Separate jobs by Compose project, ports, volumes and temporary directory. Assign SQL Server jobs to native x86-64 Linux hosts. Keep any host scheduler replaceable.
