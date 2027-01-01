# Acceptance test for the user replica

This is the full-scan reference test. Its exact row counts remain mandatory for the baseline. The [incremental tests](source-checkpoints.md) reuse the same rows and measure range transfers separately.

From a clean checkout with uv, a working local Docker command and network access for first downloads, run exactly

```sh
uv run python -m pytest
```

No separate sync, database setup, credentials, environment file, Compose or marker selection. Collect tests/integration/test_user_sync.py::test_user_sync by default. Fail on missing Docker, unavailable image, timeout or connection failure. Register the integration marker so developers may explicitly run a fast subset with -m "not integration". Keep Docker setup lazy.

## Schema

Use this same DDL on both engines. Qualify the PostgreSQL source as public."user". Always quote the table name and list columns explicitly.

```sql
CREATE TABLE "user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
);
```

Seed these synthetic rows in the order shown. Use SQL NULL and a zero-length string as distinct values.

| id | email | display_name | active |
|---:|---|---|---|
| 42 | ada@example.test | Ada O'Neil | true |
| -7 | lin@example.test | NULL | false |
| 9007199254740993 | mei@example.test | 李梅 | true |
| 0 | sam@example.test | empty string | true |

## One continuous test

Use one fresh tmp_path / "replica.duckdb". Commit each source change before calling sync_users. Reopen DuckDB independently after every call, query all four columns ordered by numeric id, compare against explicit expected Python tuples and close the reader. Also compare to an independent PostgreSQL SELECT while there is no drift. Do not derive expectations using production conversion or diff code.

| Step | Action before call | Inserted | Updated | Unchanged | Destination only | Target rows |
|---|---|---:|---:|---:|---:|---:|
| 1 | Seed source, target file absent | 4 | 0 | 0 | 0 | 4 |
| 2 | No changes | 0 | 0 | 4 | 0 | 4 |
| 3 | Apply both changes below | 1 | 1 | 3 | 0 | 5 |
| 4 | No changes | 0 | 0 | 5 | 0 | 5 |
| 5 | Delete id 42 from source | 0 | 0 | 4 | 1 | 5 |

```sql
UPDATE public."user" SET display_name = '', active = TRUE WHERE id = -7;
INSERT INTO public."user" (id, email, display_name, active)
VALUES (9, 'zoe@example.test', 'Zoë', FALSE);
```

Step 5 preserves Ada exactly. The final target equals the step 4 snapshot. This is intentional drift. T003 covers steps 1–4. T005 adds step 5 before the first milestone closes.

## Independent checks

In separate cases use a fresh source table and file. Prove a NULL to empty transition with no other field changed. Verify zero writes via a spy on the writer boundary as well as counts. Exercise empty input, both signed BIGINT limits, trailing spaces and a source value containing quotes. Induce a failure after a real write before commit, reopen to prove rollback, then retry normally.
