"""Selective PostgreSQL to DuckDB refresh for the fixed policy mappings."""

from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import batched
from pathlib import Path

import psycopg

from .changes import ChangePlan, ChangeResult, run_changes
from .events import InsertPlan, InsertResult, run_events
from .history import Summary, history_writer, preview_history
from .planner import DatePlan
from .policies import ByModified, Combined, InsertsOnly, TablePolicy
from .snapshot import table_snapshot
from .users import _require_idle_source

_TABLE = 'public."AccountHistory"'
_COLUMNS = '"ReferenceDate", "AccountId", "BalanceCents"'
# Explicit outer rows distinguish a verified empty day from a missing answer.
_SUMMARIES = """
SELECT requested.day, coalesce(s.n,0), s.digest
FROM unnest(%s::date[]) AS requested(day)
LEFT JOIN (
    SELECT "ReferenceDate", count(*) AS n,
           sha256(string_agg(int4send("ReferenceDate" - DATE '2000-01-01')
                   || int8send("AccountId") || int8send("BalanceCents"),
                   ''::bytea ORDER BY "AccountId")) AS digest
    FROM public."AccountHistory"
    WHERE "ReferenceDate" = ANY(%s::date[]) {cutoff}
    GROUP BY "ReferenceDate"
) s ON s."ReferenceDate"=requested.day
ORDER BY requested.day
"""


@dataclass(frozen=True)
class RefreshResult:
    plan: DatePlan
    completed_through: date
    summary_rows: int
    payload_rows: int
    rows_written: int
    emptied: tuple[date, ...]
    date_commits: int = 0


def _read(cur, sql, params):
    return cur.execute(sql, params).fetchall()


@contextmanager
def _snapshot(source, policy, as_of, replay):
    with table_snapshot(source, "AccountHistory") as (cur, database, clock):
        at = clock.astimezone(UTC) if as_of is None else as_of
        if type(at) is not datetime or at.utcoffset() != timedelta(0):
            raise ValueError("expected UTC source view time")
        start = policy.refresh.history_start
        if start and start > at.date():
            raise ValueError("history_start exceeds source date")
        if replay is not None and (
            type(replay) is not date or replay > at.date() or (start and replay < start)
        ):
            raise ValueError("replay outside policy")
        predicate = ' WHERE "ReferenceDate" >= %s' if start else ""
        ((first, last),) = _read(
            cur,
            f'SELECT min("ReferenceDate"),max("ReferenceDate") FROM {_TABLE}'
            + predicate,
            (start,) if start else (),
        )
        if last and last > at.date():
            raise ValueError("future source date")
        yield (
            cur,
            {
                "database": database,
                "as_of": at,
                "source_min": first,
                "source_max": last,
            },
        )


def _summaries(cur, plan):
    dates = sorted(item.day for item in plan.selected)
    if not dates:
        return {}
    start = plan.excluded_before
    cutoff = 'AND "ReferenceDate" >= %s' if start else ""
    rows = _read(
        cur,
        _SUMMARIES.format(cutoff=cutoff),
        (dates, dates, start) if start else (dates, dates),
    )
    if [r[0] for r in rows] != dates:
        raise ValueError("incomplete or unexpected summary enumeration")
    return {day: Summary(count, digest) for day, count, digest in rows}


def _apply(cur, writer, plan, seed_batch_days):
    summaries = _summaries(cur, plan)
    changed = [
        item.day
        for item in plan.selected
        if writer.saved(item.day) != summaries[item.day]
    ]
    emptied = tuple(
        day
        for day in changed
        if not summaries[day].count and writer.saved(day) is not None
    )
    start = plan.excluded_before
    sql = f'SELECT {_COLUMNS} FROM {_TABLE} WHERE "ReferenceDate" = ANY(%s::date[])'
    if start:
        sql += ' AND "ReferenceDate" >= %s'
    sql += ' ORDER BY "ReferenceDate","AccountId"'
    fetched = 0
    commits = 0
    width = seed_batch_days if plan.bootstrap else 1
    # Keep whole transactions inside the existing 32-date payload bound.
    for group in batched(plan.selected, (32 // width) * width):
        dates = [
            item.day
            for item in group
            if summaries[item.day].count
            and writer.saved(item.day) != summaries[item.day]
        ]
        payload = {day: [] for day in dates}
        if dates:
            for row in _read(cur, sql, (dates, start) if start else (dates,)):
                payload[row[0]].append(row)
                fetched += 1
            if any(len(rows) != summaries[day].count for day, rows in payload.items()):
                raise ValueError("incomplete date payload")
        for batch in batched(group, width):
            writer.apply_batch(
                tuple(
                    (item.day, summaries[item.day], tuple(payload.get(item.day, ())))
                    for item in batch
                )
            )
            commits += 1
    return RefreshResult(
        plan,
        writer.completed_through,
        len(summaries),
        fetched,
        fetched,
        emptied,
        commits,
    )


def _run(
    source,
    target,
    policy,
    job_id,
    source_id,
    as_of,
    replay,
    rebootstrap,
    preview,
    seed_batch_days=1,
):
    _require_idle_source(source, action="preview_table" if preview else "sync_table")
    if replay is not None and rebootstrap:
        raise ValueError("cannot combine replay with rebootstrap")
    if type(policy) is not TablePolicy:
        raise TypeError("expected a TablePolicy")
    if isinstance(policy.refresh, (ByModified, Combined)):
        if replay is not None or seed_batch_days != 1:
            raise ValueError("date replay and batching require ByDate")
        return run_changes(
            source, target, policy, job_id, source_id, as_of, rebootstrap, preview
        )
    if isinstance(policy.refresh, InsertsOnly):
        if as_of is not None or replay is not None or seed_batch_days != 1:
            raise ValueError("date options do not apply to InsertsOnly")
        return run_events(
            source, target, policy, job_id, source_id, rebootstrap, preview
        )
    # Validate boundaries before opening a new file. The actual snapshot must
    # start after ownership, even on a fresh replica.
    start = policy.refresh.history_start
    if replay is not None and (
        type(replay) is not date
        or (start and replay < start)
        or not Path(target).expanduser().exists()
    ):
        raise ValueError("replay outside policy or no completed seed")
    if as_of is not None:
        if type(as_of) is not datetime or as_of.utcoffset() != timedelta(0):
            raise ValueError("expected UTC source view time")
        if start and start > as_of.date():
            raise ValueError("history_start exceeds source date")
    with (
        nullcontext() if preview else history_writer(target) as writer,
        _snapshot(source, policy, as_of, replay) as (cur, view),
    ):
        args = dict(
            policy=policy,
            job_id=job_id,
            source_id=source_id,
            replay=replay,
            rebootstrap=rebootstrap,
            **view,
        )
        if preview:
            return preview_history(target, **args)
        plan = writer.start(**args)
        return _apply(cur, writer, plan, seed_batch_days)


def preview_table(
    source: psycopg.Connection,
    target: Path,
    *,
    policy: TablePolicy,
    job_id: str,
    source_id: str,
    as_of: datetime | None = None,
    replay: date | None = None,
    rebootstrap: bool = False,
) -> DatePlan | InsertPlan | ChangePlan:
    """Inspect eligible bounds and saved progress without creating a replica."""
    return _run(
        source, target, policy, job_id, source_id, as_of, replay, rebootstrap, True
    )


def sync_table(
    source: psycopg.Connection,
    target: Path,
    *,
    policy: TablePolicy,
    job_id: str,
    source_id: str,
    as_of: datetime | None = None,
    replay: date | None = None,
    rebootstrap: bool = False,
    seed_batch_days: int = 1,
) -> RefreshResult | InsertResult | ChangeResult:
    """Refresh one snapshot. Insert-only runs commit the entire ID interval once.

    ByDate can group 1–32 seed dates per commit, then one per refresh.

    Supply as_of only for controlled test clocks. A failed seed group is retried
    as a whole. Changing the group size never invalidates committed progress.
    """
    if type(seed_batch_days) is not int or not 1 <= seed_batch_days <= 32:
        raise ValueError("seed_batch_days must be an integer from 1 to 32")
    return _run(
        source,
        target,
        policy,
        job_id,
        source_id,
        as_of,
        replay,
        rebootstrap,
        False,
        seed_batch_days,
    )
