# Account history controls and restart tests

Run the small disposable PostgreSQL 17 control with Docker and the DuckDB recovery suite with or without Docker.

```sh
uv run python -m pytest tests/integration/test_history_controls.py
uv run python -m pytest tests/test_history.py
uv run python -m tests.integration.history_cases --scale 100 > history-control.json
```

The final command is an opt-in measurement. It creates a disposable container and a temporary DuckDB file. Keep its JSON output with the machine and PostgreSQL version when comparing runs. Both queries use the same read-only repeatable-read snapshot. Each runs once to count rows transferred and again under EXPLAIN ANALYZE for the plan, shared blocks read and hits. These are warm measurements. A shared block read may come from the OS cache. Summary transfer savings alone do not show reduced source work.

The [fixture](../tests/integration/history_cases.py) uses seed 1729 and 730 dates ending 2027-01-14. Each populated date repeats IDs −7 and 9007199254740993 plus either one or two groups of nonnegative IDs of the requested scale. December 8 is empty. At scale 1 the full copy transfers 2,552 rows and the all-date control transfers 729 summaries. PostgreSQL hashes ordered 20-byte records of signed big-endian days since 2000-01-01, account ID and integer cents. Tests independently construct these bytes. Both controls visit every populated date. The reference keeps rows in memory and aggregates a whole day at a time on PostgreSQL.

The [step tests](../tests/integration/test_history_controls.py) check full and limited source rows around December 3, corrections, filling a gap, an earlier backfill and deletion. A frozen replica makes stale values, missing rows and retained extras independently observable.

## Destination contract

The internal [history writer](../src/tollipon/history.py) manages one fixed mapping in a file. The [selective PostgreSQL reader](table-policies.md#database-calls) owns its snapshot. Acquire the writer before opening the snapshot and close the snapshot before releasing the writer. Call `start` once with stable identities, eligible bounds, policy and source view time. Reopen after any failure. Bindings include the source database and versioned mapping. A changed identity or policy requires explicit `rebootstrap=True`. This resets progress atomically while retaining rows, including any now outside the cutoff. Use a fresh file when those rows must be absent.

- `tollipon.history_binding` persists even if no eligible data exists. A null completed window indicates an unfinished seed.
- `tollipon.history_dates` holds the latest committed source count, digest, check time, deadline and charge per date. Today's charged checks give the spent UTC budget. An absent row means unknown. An empty check has count zero and no digest.
- Supply a complete source summary for each selected day. Supply rows only for a changed populated day. The reader must guarantee snapshot consistency and completeness. Each transaction upserts rows, records the check and, for the last selected day, advances the window. Deferred historical dates keep their prior checks. An empty selection can complete immediately.
- Use separate files for the full-copy baseline. It refuses files containing range or date metadata. The whole-table range reader never retires selective progress. External writes or restores require explicit rebootstrap.

See the [refresh policy](table-policies.md) and [checkpoint contract](source-checkpoints.md) for the remaining reader requirements.
