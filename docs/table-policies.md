# Table refresh policies

**Proposed interface.** [Decision 0003](decisions/0003-refresh-policies.md) records the agreed direction. The examples are design targets. No policy API ships in the current release. For work order and prerequisites, see the [roadmap](roadmap.md#4-table-refresh-policies).

## Start in Python

A table owner knows that corrections to last week's balances matter within minutes. Corrections to last month's balances can wait a day. Two-year-old rows deserve occasional checks. A single owner-written function can express that choice for several tables.

```python
from datetime import timedelta
from tollipon.policies import ByDate, TablePolicy, Tier

def account_policy(table, *, minutes=15):
    return TablePolicy(
        table=table,
        key=("ReferenceDate", "AccountId"),
        refresh=ByDate(
            column="ReferenceDate",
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

Call the same factory from a script, notebook or worker. For example, a test job could choose `account_policy("AccountHistory", minutes=60)` before its first run. The returned Python object is the input to both operations.

```python
from tollipon import preview_table, sync_table

# The caller provides an idle source connection and a destination path.
job = dict(policy=policy, job_id="history-edge", source_id="ledger")
preview = preview_table(source, target, **job)
result = sync_table(source, target, **job)
```

Preview is read-only, including when the file does not exist. It shows the proposed dates, reasons, limits and exclusions. Execution recomputes the plan under the writer lock against fresh state. A caller can use cron, a worker or an ordinary Python loop. One invocation does the work due at that time. A 15-minute goal requires sufficiently frequent calls and time to finish the work.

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

1. **Seed.** Use a full initial copy, independent of the later daily quota. Freeze the source view and the run time. For the experiment, track dates from the first source date through today, including gaps. An initially empty table still records its completed bootstrap. Check for a new earlier minimum on later runs so backdated history enters the queue. For this fixture reject null and future dates before advancing progress. Never derive the boundary from the destination maximum.
2. **Select.** Schedule never-checked units first within each tier. A checked unit is due at its saved source view time plus its interval. At equality it is due, after that it is overdue. Preserve an earlier outstanding deadline as a date changes tiers. After a complete recheck, use the tier at that check. Use the oldest deadline first with ascending date as the tie-breaker. Keep the recent and daily work independent of the historical quota.
3. **Catch up.** On a change of day include each missed day's recent window. With previous completed source date P and current date D, the combined inclusive span starts at P + 1 day − 7 days and ends at D for the example. On a same-day run recheck only due dates. The first run after a long outage may need extra batches. Retain any unfinished dates and their original deadlines even if they age into a slower tier. Never advance the completed window past a gap.
4. **Spread history across days.** After due history, spend remaining capacity on historical dates with the earliest future deadlines. Exclude dates already checked today. Count distinct completed historical dates against a persisted per-replica, per-table UTC day budget across all invocations. A retry of the same committed work cannot spend it twice. Report insufficient capacity and remaining backlog. Keep skipped work pending. A manual date replay is separately requested and cannot move the normal sweep past other dates.
5. **Apply.** Restrict source queries to the selected dates before hashing or fetching rows. Only compare complete, stable units against their own saved source summaries. Commit each unit's rows, summary and completed check together. A complete matching summary can advance its check time without fetching payload or writing replica rows. Any failure preserves the last committed work. Report late and skipped work even if the current invocation succeeds.

For 730 equally populated dates, eight recent dates cover about 1.1% of the rows. There are 23 daily dates and 699 historical dates. At 25 distinct historical dates per day, a fixed historical set needs 28 successful days to visit. At 20 it needs 35, so a 30-day target is infeasible at that rate. These counts describe eligibility. Actual source I/O depends on the execution plan and repeated visits. Measure it.

### Recovery and evidence

Keep [the checkpoint contract](source-checkpoints.md) for the existing complete scan. A selective run must explicitly identify which units it examined. **Unvisited, examined empty and failed are different outcomes.** Never pass a filtered result to the current whole-table retirement loop. A verified empty date retires its digest, retains its check time and preserves destination rows. A failed or unvisited date keeps its old state. Partial results cannot certify a whole date.

Bind progress to replica, job, source, mapping and a versioned selection policy. Run bounds, time and queue positions are mutable state. Reject unsafe reuse after a policy or source change and require explicit rebootstrap in the first experiment. A full-copy writer must refuse a managed destination or atomically invalidate its progress. Keep one writer, one source snapshot per run and data plus progress in the same destination transaction. On lost commit acknowledgment reopen before deciding what to repeat.

Report the frozen source time, last completed window, dates due, checked, deferred and excluded, oldest outstanding deadline, summary and payload counts, writes and conversion warnings. Report a never-checked date as unknown. A successful check describes the source view at that time. Verifying actual replica contents requires an independent comparison.

## Other owner choices

These are later proposals. Keep them out of the first date experiment.

| Python choice | Action | Known omission |
|---|---|---|
| `InsertsOnly("EventId", overlap_ids=1000)` | Read above the saved insertion ID through a frozen upper bound, also rereading the last 1,000 ID values. Insert missing keys only. | Edits and late inserts below the overlap. ID 102 can become visible before 101. |
| `ByModified("ModifiedAt", overlap=timedelta(minutes=30))` | Include inserts and edits in a half-open timestamp interval, starting before the last completed boundary. Page by unrounded time and full key. | Missing or backdated stamps and commits later than the overlap. |
| Several signals | Union selected keys, deduplicate by full key and fetch the authoritative row once from the same view. | Changes outside every signal. Require explicit upsert behavior before combining rules. |

A new insertion ID can find a backdated insert. A reliable modification timestamp can find an old correction. A maximum account number cannot identify new dates for existing accounts. Never combine independent column maxima into a fictitious last row. Preserve destination-only rows for every strategy.

## Value choices are separate

Keep identifiers, joins, ordering, timestamps used as cursors and range boundaries lossless. Preserve NULL, empty strings and trailing spaces. Use normal typed driver values. Explain encoding, truncation, time precision and rounding risks before a run. A failed or unsupported conversion must leave that batch uncommitted. Later the owner could choose a double for an analytical measure and decimals for balances. Keep exact comparisons for the current fixtures and avoid requiring matching source and destination byte encodings.

## Acceptance examples

Use a fake clock and independently known rows. No sleeps or production hosts.

| Setup | Expected evidence |
|---|---|
| Check at 10:00 UTC for an age-2 date | Skip at 10:14:59, due at 10:15, overdue at 10:15:01 if still unchecked. |
| A completed 31 December sweep, next run 14 January | The recent catch-up includes 25 December through 14 January, 21 dates, plus any other due work. |
| A 120-day-old balance changes with no timestamp | A recent refresh leaves it alone. The historical check finds it. An excluded history policy warns it may remain stale. |
| Full quota at noon, another call at 15:00 | No extra historical quota. Due recent and daily dates still run. Reopening the file preserves the limit. |
| A date disappears, another was outside the query and a third read fails | Only a confirmed empty unit can retire its digest. No replica rows are deleted. Interrupted work remains due. |
| Failure before commit and lost acknowledgment after commit | Reopen, compare independent rows and progress, retry without skipping or charging a date twice. |

Compare source reads, CPU when available, payload bytes, writes, elapsed time and independently observed omissions against full copying and all-date summaries. Keep the evidence specific to the tested engine. No production defaults change without review.
