# Table refresh policies

**Available now.** Python table policies, optional JSON exchange and a deterministic in-memory date planner. The [DuckDB coverage store](history-controls.md) accepts complete units from a caller. Run `uv run python examples/account_history.py` from the repository root. The [roadmap](roadmap.md#4-table-refresh-policies) tracks the [PostgreSQL comparison](freshness.md). See [decision 0003](decisions/0003-refresh-policies.md) for the design.

## Start in Python

A table owner knows that corrections to last week's balances matter within minutes. Corrections to last month's balances can wait a day. Two-year-old rows deserve occasional checks. A single owner-written function can express that choice for several tables.

```python
from datetime import timedelta
from tollipon.policies import ByDate, TablePolicy, Tier

def account_policy(table, *, minutes=15, history_start=None):
    return TablePolicy(
        table=table,
        key=("ReferenceDate", "AccountId"),
        refresh=ByDate(
            column="ReferenceDate",
            history_start=history_start,
            tiers=(
                Tier(through_day=7, every=timedelta(minutes=minutes)),
                Tier(through_day=30, every=timedelta(days=1)),
                Tier(through_day=None, every=timedelta(days=30)),
            ),
            history_dates_per_day=25,
        ),
    )

policy = account_policy("AccountHistory")
```

Call the [same factory](../examples/account_history.py) from a script, notebook or worker. Supply single Python identifiers for the table and column names, preserving case. Use tuples for the ordered key and tiers.

### Plan without a database

```python
from datetime import UTC, date, datetime
from tollipon.planner import Checked, Coverage, plan_dates

clock = datetime(2027, 1, 14, 10, tzinfo=UTC)
bounds = dict(source_min=date(2027, 1, 1), source_max=clock.date())
seed = plan_dates(policy, as_of=clock, **bounds)
assert len(seed.selected) == 14

# Simulate success for the entire seed. Never record unfinished work.
checks = {item.day: Checked(clock, charged=item.charged) for item in seed.selected}
coverage = Coverage(policy, completed_through=clock.date(), checks=checks)
next_run = plan_dates(policy, as_of=clock + timedelta(minutes=15),
                      coverage=coverage, **bounds)
assert len(next_run.selected) == 8
```

Supply actual source date bounds, or two `None` values for an empty source. The planner includes calendar gaps through the source date and rechecks previously covered dates even if the source shrinks. Use an aware UTC clock. The planner performs no I/O and never modifies its inputs.

- Omit coverage for an initial copy. For an interrupted seed, pass `completed_through=None` and the checks already committed. For later runs keep the last fully completed window date until all its required work succeeds. An empty completed seed still needs that date.
- `selected` lists work in tier order with a reason, date, previous deadline when known and a flag indicating whether success consumes quota. Save the source view time and charge flag exactly once for each committed check. The last check's tier determines its deadline even when a date ages into a slower tier.
- `deferred` lists unfinished historical work blocked by quota. `excluded` lists dates skipped by a disabled tier. `excluded_before` reports the fixed cutoff without enumerating excluded history. Future early rotations outside the budget are neither overdue nor deferred.
- `history_used` counts today's committed charges. `history_remaining` is projected after the proposed selection succeeds. `rotation_days` and `insufficient_capacity` compare a **fixed** historical set with the daily budget. They cannot guarantee a deadline for a growing source.

### Database calls

Use an idle psycopg connection and a DuckDB file path. The supported date mapping is exactly `public."AccountHistory"` with non-null `ReferenceDate DATE`, `AccountId BIGINT` and `BalanceCents BIGINT` in that order and a primary key on the first two columns. The reader rejects incompatible types, row-level security, inheritance and future dates. Only use an injected UTC `as_of` for tests. Normal calls take the PostgreSQL transaction time.

```python
from tollipon import preview_table, sync_table

# The caller provides an idle source connection and a destination path.
job = dict(policy=policy, job_id="history-edge", source_id="ledger")
preview = preview_table(source, target, **job)
result = sync_table(source, target, **job)
```

Preview is read-only, including when the file does not exist. It shows the proposed dates, reasons, limits and exclusions. Execution recomputes the plan under the writer lock against fresh state. A caller can use cron, a worker or an ordinary Python loop. One invocation does the work due at that time. A 15-minute goal requires sufficiently frequent calls and time to finish the work.

Read `preview.selected` or `result.plan.selected` for reasons and deadlines. Both plans expose `excluded_before` as the exclusive end of the omitted interval. `None` means no lower bound. The result reports completed window, summaries, payload rows, upserts and newly emptied dates. A date upsert can include unchanged accounts. No operation propagates deletes.

To check a single date after seeding, use `sync_table(source, target, replay=date(2026, 12, 3), **job)`. This explicit override can revisit disabled history inside the cutoff. It preserves automatic quota and leaves the completed window alone. For a deliberate policy or identity change, preview with `rebootstrap=True` and pass it once to sync. After interruption retry without this flag to resume. Earlier rows survive narrowing. See [restart rules](history-controls.md) and [measurements](freshness.md).

### Group commits during the initial copy

```python
result = sync_table(source, target, **job, seed_batch_days=32)
print(result.date_commits)
```

The default commits one complete date at a time. A positive integer through 32 groups dates in planner order during initial copy or rebootstrap. Each group writes its rows and individual checkpoints in one transaction. A 730-date seed at width 32 needs 23 date commits. This count excludes binding setup. The final group also completes the window. A failed transaction leaves the group pending, so larger groups can require more retry work. Reopen after a lost acknowledgment. You may change the width on retry without resetting coverage.

Each later automatic or manual check still commits one date at a time. The width controls transactions independently of the daily history budget. Dates can contain many rows, so consider peak memory as well as commit cost. See the [timing sweep](freshness.md#measure-when-a-selective-refresh-becomes-faster).

### Limited test replicas

By default the initial copy includes all available history. For a smaller test replica, choose the earliest `ReferenceDate` to include.

```python
from datetime import date

test_policy = account_policy("AccountHistory", history_start=date(2026, 12, 3))
```

On 1 January 2027 this selects 30 calendar dates, including both endpoints. On 2 January it covers 31. The start stays fixed across runs. A rolling retention rule would be a separate feature.

| Owner choice | Initial copy | Later runs |
|---|---|---|
| Omit `history_start` | All available history | Follow the refresh tiers. |
| Supply `history_start` | Dates on or after the boundary | Apply tiers inside that scope. Earlier backfills stay excluded. |
| Set the last tier's `every=None` | All dates allowed by the start date | Stop revisiting dates in that tier. Existing rows remain. |

For a limited replica, preview and every result must show the boundary and partial coverage, even when there are no eligible rows. Report the excluded interval separately from unchecked, overdue or confirmed empty dates. Do not scan older rows just to count them. A sample message follows.

> Limited history. Only rows dated 2026-12-03 or later are in scope. The number of earlier rows is unknown.

Accept a Python `date` or `None`. Reject timestamps and a start after the frozen source date before any write. Optional JSON uses an ISO `YYYY-MM-DD` string or `null`. Omission and `None` mean the same thing. Bind the resolved start to the policy identity. Changing or removing it requires explicit rebootstrap in this experiment. Widening must visit newly included dates. Narrowing never deletes destination rows. Use a fresh destination if older rows must be absent.

### Optional JSON exchange

```python
encoded = policy.to_json()
assert TablePolicy.from_json(encoded) == policy
```

The plain value contains a version, exact ordered identifiers, the refresh kind, ordered tiers with integer seconds and the budget. Use the standard library. Convert lists back to tuples and validate through the same constructors. Reject unknown versions, duplicate or unknown fields, invalid types and negative or fractional intervals. Never serialize connections, secrets, arbitrary code or mutable replica progress. User functions run as ordinary trusted Python in the caller. An agent loading JSON never imports or executes user code. Use the resolved values for policy identity, independent of object IDs, formatting and field order in JSON.

## Timing contract for the first experiment

Use PostgreSQL `public."AccountHistory"` with primary key `("ReferenceDate", "AccountId")` and a DuckDB replica. Start with a non-null SQL DATE and UTC. Age is the difference in calendar dates between the frozen source date and the row date. Visit each complete date as one unit. The first matching inclusive upper bound wins.

| Age in days | Example target between checks | Work |
|---|---|---|
| 0–7 | 15 minutes | Check today and seven prior dates when due. |
| 8–30 | 24 hours | Recheck each due date once, including on quiet days. |
| 31 and older | 30 days | Rotate through the oldest checks, at most 25 historical dates per UTC day. |

These are example values. Accept strictly increasing nonnegative day bounds, one final open tier and positive whole-second intervals. Reserve an explicit final `every=None` for a deliberate exclusion after the initial load. Require a positive history budget for a timed final tier and omit it for an excluded tier. Never interpret exhaustion as permission to ignore history. Reject ambiguous combinations and explain what could be missed. Keep the current full-coverage path for users who supply no policy.

### Planning one run

1. **Seed.** Freeze the source view and run time. Copy the full eligible interval independently of the later daily quota. With a cutoff, bind `ReferenceDate >= history_start` in source discovery, summaries and payload reads. Otherwise begin at the earliest source date. Track eligible dates through today, including gaps. Record completed bootstrap even when there are no eligible rows. Reject null and future source dates for this fixture. Never derive the boundary from the destination maximum.
2. **Select.** Schedule never-checked units first within each tier. A checked unit is due at its saved source view time plus its interval. At equality it is due, after that it is overdue. Preserve an earlier outstanding deadline as a date changes tiers. After a complete recheck, use the tier at that check. Use the oldest deadline first with ascending date as the tie-breaker. Keep the recent and daily work independent of the historical quota.
3. **Catch up.** On a change of day include each missed day's recent window. With previous completed source date P and current date D, the combined inclusive span starts at P + 1 day − 7 days and ends at D for the example. On a same-day run recheck only due dates. The first run after a long outage may need extra batches. Retain any unfinished dates and their original deadlines even if they age into a slower tier. Never advance the completed window past a gap.
4. **Spread history across days.** After due history, spend remaining capacity on historical dates with the earliest future deadlines. Exclude dates already checked today. Count distinct completed historical dates against a persisted per-replica, per-table UTC day budget across all invocations. A retry of the same committed work cannot spend it twice. Report insufficient capacity and remaining backlog. Keep skipped work pending. A manual date replay is separately requested and cannot move the normal sweep past other dates.
5. **Apply.** Restrict source queries to the selected dates before hashing or fetching rows. Only compare complete, stable units against their own saved source summaries. Commit each unit's rows, summary and completed check together. A complete matching summary can advance its check time without fetching payload or writing replica rows. Any failure preserves the last committed work. Report late and skipped work even if the current invocation succeeds.

Apply the lower bound before scheduling any work, including retries, catch-up and historical rotation. Reject a manual replay outside the scope. Check for earlier source minima only within eligible dates. Excluded dates create no checkpoints, deadlines or quota charges. They cannot block window completion.

For 730 equally populated dates with no cutoff, eight recent dates cover about 1.1% of the rows. There are 23 daily dates and 699 historical dates. At 25 distinct historical dates per day, a fixed historical set needs 28 successful days to visit. At 20 it needs 35, so a 30-day target is infeasible at that rate.

In the [growing-history test](../tests/test_planner.py), a new date enters history each day with a daily check due. This leaves 24 of 25 checks for the original historical dates. Visiting all 699 takes 30 days. These counts describe eligible dates. Measure actual source I/O separately.

### Recovery and evidence

Keep [the checkpoint contract](source-checkpoints.md) for the existing complete scan. A selective run must explicitly identify which units it examined. **Unvisited, examined empty and failed are different outcomes.** Never pass a filtered result to the current whole-table retirement loop. A verified empty date retires its digest, retains its check time and preserves destination rows. A failed or unvisited date keeps its old state. Partial results cannot certify a whole date.

Bind progress to replica, job, source, mapping and a versioned selection policy. Run bounds, time and queue positions are mutable state. Reject unsafe reuse after a policy or source change and require explicit rebootstrap in the first experiment. A full-copy writer must refuse a managed destination or atomically invalidate its progress. Keep one writer, one source snapshot per run and data plus progress in the same destination transaction. On lost commit acknowledgment reopen before deciding what to repeat.

Report the frozen source time, last completed window, dates due, checked, deferred and excluded, oldest outstanding deadline, summary and payload counts, writes and conversion warnings. Report a never-checked date as unknown. A successful check describes the source view at that time. Verifying actual replica contents requires an independent comparison.

## Other owner choices

[Insert-only replication](insert-only.md) is available for the fixed LedgerEvent mapping. [Timestamp and combined upsert policies](change-discovery.md) support AccountChange.

| Python choice | Action | Known omission |
|---|---|---|
| `InsertsOnly("EventId", overlap_ids=1000)` | Read above the saved insertion ID through a frozen upper bound, also rereading the last 1,000 ID values. Insert missing keys only. | Edits and late inserts below the overlap. ID 102 can become visible before 101. |
| `ByModified("ModifiedAt", overlap=timedelta(minutes=30))` | Include inserts and edits in a half-open timestamp interval, starting before the last completed boundary. Page by unrounded time and full key. | Missing or backdated stamps and commits later than the overlap. |
| `Combined(..., on_conflict="upsert")` | Union selected keys, deduplicate by full key and fetch the authoritative row once from the same view. | Changes outside every signal. Require explicit upsert behavior before combining rules. |

A new insertion ID can find a backdated insert. A reliable modification timestamp can find an old correction. A maximum account number cannot identify new dates for existing accounts. Never combine independent column maxima into a fictitious last row. Preserve destination-only rows for every strategy.

## Value choices are separate

Keep identifiers, joins, ordering, timestamps used as cursors and range boundaries lossless. Preserve NULL, empty strings and trailing spaces. Use normal typed driver values. Explain encoding, truncation, time precision and rounding risks before a run. A failed or unsupported conversion must leave that batch uncommitted. Later the owner could choose a double for an analytical measure and decimals for balances. Keep exact comparisons for the current fixtures and avoid requiring matching source and destination byte encodings.

## Acceptance examples

Use a fake clock and independently known rows. No sleeps or production hosts.

| Setup | Expected evidence |
|---|---|
| Seed on 1 January 2027 with a 3 December 2026 start | Rows on 2 December are excluded. Rows on 3 December are included. Preview and sync report the same limit. No earlier payload or hash is requested. |
| Only pre-cutoff rows exist, then an eligible row arrives | The first run records limited, empty coverage. A later run picks up the eligible row when due. Earlier inserts remain excluded across restart. |
| The owner widens or removes the cutoff | Reject reuse of the old binding. A deliberate new bootstrap includes newly eligible history. Existing target-only rows survive. |
| Check at 10:00 UTC for an age-2 date | Skip at 10:14:59, due at 10:15, overdue at 10:15:01 if still unchecked. |
| A completed 31 December sweep, next run 14 January | The recent catch-up includes 25 December through 14 January, 21 dates, plus any other due work. |
| An eligible 120-day-old balance changes with no timestamp | A recent refresh leaves it alone. The historical check finds it. A disabled historical tier warns it may remain stale. |
| Full quota at noon, another call at 15:00 | No extra historical quota. Due recent and daily dates still run. Reopening the file preserves the limit. |
| A date disappears, another was outside the query and a third read fails | Only a confirmed empty unit can retire its digest. No replica rows are deleted. Interrupted work remains due. |
| Failure before commit and lost acknowledgment after commit | Reopen, compare independent rows and progress, retry without skipping or charging a date twice. |

Compare source reads, CPU when available, payload bytes, writes, elapsed time and independently observed omissions against full copying and all-date summaries. Keep the evidence specific to the tested engine. No production defaults change without review.
