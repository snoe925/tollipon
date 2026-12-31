# POC roadmap

1. Run [T001](../tasks/T001-postgres.md) and [T002](../tasks/T002-fixtures.md) independently.
2. Run [T003](../tasks/T003-duckdb.md) after both merge. Record the baseline and repeat-run evidence.
3. Run [T004](../tasks/T004-sqlserver.md) on a compatible Linux host. Reuse the fixtures.
4. Introduce shared fingerprint vectors and measure performance against the baseline.
5. Automate dispatch after two different runners have reproduced the checks.

Before dispatch, inspect the repository for existing conventions. Use the existing Python project and run `uv run ruff check` and `uv run pytest` as in CI. The watcher can start with a single dispatcher, one active claim per issue and manual recovery of expired claims.
