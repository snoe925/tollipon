# Discover changes by timestamp, insertion ID and date

Start with `ByModified` when the source reliably stamps every insert and edit. Use `Combined` when a new event can be backdated or a correction can arrive with an old timestamp. Combined discovery costs extra reads and can still miss changes.

## Supported PostgreSQL mapping

Use this exact column order and primary key. The timestamp index supports deterministic ordering. The unique ID index supports the combined option. Keep the reference date, account key and event ID stable.

```sql
CREATE TABLE public."AccountChange" (
    "ReferenceDate" DATE NOT NULL,
    "AccountId" BIGINT NOT NULL,
    "BalanceCents" BIGINT NOT NULL,
    "EventId" BIGINT NOT NULL UNIQUE,
    "ModifiedAt" TIMESTAMPTZ(6) NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY ("ReferenceDate", "AccountId")
);
CREATE INDEX changed_keys ON public."AccountChange"
    ("ModifiedAt", "ReferenceDate", "AccountId");
```

A default stamps new rows only. Keep the timestamp current on updates in the source application or a database trigger. The [integration tests](../tests/integration/test_changes.py) include a trigger example and deliberately unreliable stamps. Use finite dates and timestamps within Python's supported range. The reader rejects nullable timestamps and reduced timestamp precision. Time spent between stamping and committing matters even with a reliable trigger.

## Python

Use a separate DuckDB file for each independent replica. Supply an idle psycopg connection as `source`. Both policies upsert existing rows, insert missing keys and retain destination-only rows.

```python
from datetime import timedelta
from pathlib import Path

from tollipon import preview_table, sync_table
from tollipon.policies import ById, ByModified, Combined, RecentDates, TablePolicy

stamp = ByModified("ModifiedAt", overlap=timedelta(minutes=30))
signals = Combined(
    modified=stamp,
    ids=ById("EventId", overlap_ids=2),
    recent=RecentDates("ReferenceDate", days=8),
    on_conflict="upsert",
)
policy = TablePolicy("AccountChange", ("ReferenceDate", "AccountId"), signals)
target = Path("changes.duckdb")
job = dict(policy=policy, job_id="edge", source_id="ledger")
plan = preview_table(source, target, **job)
result = sync_table(source, target, **job)
print(result.plan, result.payload_rows, result.rows_written)
assert TablePolicy.from_json(policy.to_json()) == policy
```

For timestamp-only replication pass `stamp` as the third argument to `TablePolicy`. The [example factory](../examples/combined.py) builds either choice. The optional JSON form stores overlap as integer microseconds. `ById` discovers keys. It cannot be used alone. The standalone [InsertsOnly](insert-only.md) policy preserves existing values and is rejected inside a combination.

## What gets examined

- **Modification time.** The first timestamp scan includes rows strictly before the PostgreSQL transaction clock. Later runs start at the last committed clock minus overlap, inclusive. They stop before the current clock. The upper endpoint belongs to the next interval. UTC microseconds are preserved without float conversion. Supply `as_of` only for controlled tests.
- **Insertion IDs.** Combined runs also consider IDs through a frozen maximum using the [integer overlap rule](insert-only.md#choosing-the-overlap). The initial run examines all visible IDs. The maximum never retreats.
- **Recent dates.** Combined runs check the last N UTC dates including today on every call. After missed days the check extends back to include every missed window. Each summary covers a full date, including gaps. PostgreSQL hashes rows ordered by account ID using the [history format](history-controls.md) followed by the event ID and PostgreSQL binary timestamp. Changed populated dates qualify for payload. Empty dates retire only their digest.

The three signals are independent. A row at the exact upper timestamp may qualify immediately by ID or date. A single SQL query combines the predicates with OR over the composite primary key. A server cursor orders results by timestamp, reference date and account ID and fetches up to 4,096 rows per page. Repeated timestamps across pages cannot move the boundary. Unchanged overlapping values are excluded from destination updates.

## Recovery and limits

The writer takes one repeatable-read source view. DuckDB commits all pages, the timestamp boundary, the independent ID maximum and the date checks together. A failed page rolls back the entire run. Reopen after a lost acknowledgment. No date coverage is recorded just because an individual row was copied. A binding change requires explicit `rebootstrap=True` and keeps destination extras. External replica edits require separate verification. Large runs or long outages can require a large transaction, and a large date can need substantial memory during hashing.

A delayed transaction can commit below the overlap. A stale stamp on an older row outside both the recent window and the ID tail can escape all three signals indefinitely. A successful run cannot certify the absence of these changes. Deletes and key changes do not remove prior destination rows. Use independent audits when required.

## Reproduce the comparison

```sh
uv run python -m pytest tests/test_changes.py tests/integration/test_changes.py
uv run --locked python -m tests.integration.signals --scale 100 --repeats 3 --plans > signals.jsonl
```

A new PR titled with `[signals]` runs the comparison without verbose plans. Each repeat seeds fresh PostgreSQL 17 and DuckDB files, alternating which policy runs first. Both see identical quiescent data in each phase. Scale 100 gives 110,858 rows over 730 calendar dates. The experiment updates one account on each of 729 populated dates with one reliable timestamp, then introduces a backdated insert, a recent edit and an old edit with stale stamps.

The independent audit counts missing keys and stale values separately. Timings include sync and exclude audits and plan collection. Logical blocks sum shared reads and hits on separate warm EXPLAIN ANALYZE replays of the data queries, including maximum discovery and date summaries. The replay plan can differ from the server cursor plan. These counts measure logical work and exclude schema validation. CPU and physical I/O savings are unknown.
