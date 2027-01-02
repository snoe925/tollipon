# Copy newly visible events by insertion ID

Use this PostgreSQL to DuckDB mapping for an append-only event log when existing keys should keep their first copied values. This first implementation supports exactly the following source shape.

```sql
CREATE TABLE public."LedgerEvent" (
    "EventId" BIGINT PRIMARY KEY,
    "AmountCents" BIGINT NOT NULL
)
```

Use a stable, non-secret logical source ID. Supply an idle psycopg connection and the destination file path. A preview reads the saved binding and the source maximum without creating a file. Sync takes a fresh source snapshot after acquiring the destination writer.

```python
from pathlib import Path

from tollipon import preview_table, sync_table
from tollipon.policies import InsertsOnly, TablePolicy

policy = TablePolicy(
    table="LedgerEvent",
    key=("EventId",),
    refresh=InsertsOnly("EventId", overlap_ids=2),
)
target = Path("events.duckdb")
job = dict(policy=policy, job_id="edge-events", source_id="ledger")
plan = preview_table(source, target, **job)
print(plan.previous_id, plan.lower_inclusive, plan.source_max, plan.warning)
result = sync_table(source, target, **job)
print(result.saved_id, result.payload_rows, result.rows_written)
assert TablePolicy.from_json(policy.to_json()) == policy
```

## Choosing the overlap

The default `overlap_ids=0` reads strictly above the saved source maximum. This works for complete insert discovery only when no transaction can make an older key visible later. Sequence allocation alone cannot guarantee commit order.

With saved maximum 102 and next visible maximum 200, the overlap counts integer values, including gaps.

| Overlap | Inclusive read | If 101 just became visible |
|---:|---|---|
| 0 | 103–200 | Missed |
| 1 | 102–200 | Missed |
| 2 | 101–200 | Inserted |
| 4 | 99–200 | Inserted |

Choose an overlap large enough for the worst expected ID distance between allocation and visibility. Earlier arrivals can remain missing indefinitely. The [integration test](../tests/integration/test_events.py) holds 101 uncommitted while 102 is replicated. Both bounds use exact signed 64-bit IDs, with Python arithmetic before clipping. The first run reads through the source maximum from the bottom of the signed range. A null lower bound in the plan means no read is due.

## Progress and retries

The reader obtains the maximum and reads ordered pages of up to 4,096 rows in one read-only repeatable-read view. Each page starts after the last ID returned. A single DuckDB transaction inserts missing keys and advances `tollipon.event_binding.last_id`. Changing an existing amount, deleting a source event or adding a higher ID only at the destination does not change that event or advance the cursor. Empty initial sources retain a binding with null progress. The saved maximum never retreats when a source shrinks.

A failed page rolls back the whole interval. After an uncertain commit, reopen and run again. The page bound limits client transfers per fetch. Transaction size and retry cost still grow with the entire new interval. Plan large initial loads accordingly.

Changing the overlap or source identity requires an explicit `rebootstrap=True`. This re-examines all currently visible IDs and fills missing keys while preserving prior amounts and destination-only rows. Use a fresh replica when existing values must change. This policy never applies updates, including inside the overlap. Use [date refresh](table-policies.md#database-calls) for the separate mutable account-history example.

Run `uv run python -m pytest tests/test_events.py tests/integration/test_events.py` with Docker.
