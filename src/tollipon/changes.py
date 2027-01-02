"""Timestamp and combined discovery on a single PostgreSQL source view."""

from collections import Counter
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

from psycopg.rows import tuple_row

from .change_store import ChangeStore, Progress
from .events import _bigint, _destination
from .events import _plan as _id_plan
from .history import Summary, _transaction
from .policies import Combined
from .snapshot import table_snapshot
from .users import UnsupportedSchemaError, _require_run_identity

_PAGE = 4096
_MAPPING = "public.AccountChange->main.AccountChange/date-i64-i64-i64-tstz/pg-send-v1"
_VALIDATION = """
SELECT a.atttypmod, i.indkey::text, i.indisunique
FROM pg_attribute a JOIN pg_index i ON i.indrelid=a.attrelid
JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
WHERE a.attrelid='public."AccountChange"'::regclass AND a.attnum=5
 AND i.indisvalid AND i.indisready AND i.indpred IS NULL AND am.amname='btree'
"""
_SUMMARIES = """
SELECT days.d,coalesce(s.n,0),s.digest
FROM (SELECT %s::date + i AS d FROM generate_series(0,%s::int) AS series(i)) days
LEFT JOIN (
 SELECT "ReferenceDate",count(*) AS n,
        sha256(string_agg(int4send("ReferenceDate"-DATE '2000-01-01')
           ||int8send("AccountId")||int8send("BalanceCents")||int8send("EventId")
           ||timestamptz_send("ModifiedAt"),''::bytea ORDER BY "AccountId")) AS digest
 FROM public."AccountChange" WHERE "ReferenceDate" BETWEEN %s AND %s GROUP BY 1
) s ON s."ReferenceDate"=days.d ORDER BY days.d
"""


@dataclass(frozen=True, slots=True)
class ChangePlan:
    lower_inclusive: datetime | None
    upper_exclusive: datetime
    first_id: int | None
    source_max: int | None
    recent_start: date | None
    warning: str = (
        "Stale timestamps and commits outside the overlap can escape discovery."
    )


@dataclass(frozen=True, slots=True)
class ChangeResult:
    plan: ChangePlan
    saved_id: int | None
    summary_rows: int
    payload_rows: int
    rows_written: int
    pages: int


def _utc(value):
    if type(value) is not datetime or value.utcoffset() != timedelta(0):
        raise ValueError("expected a timezone-aware UTC boundary")
    return value.astimezone(UTC)


def _plan(rule, previous, at, maximum):
    at = _utc(at)
    combined = isinstance(rule, Combined)
    modified = rule.modified if combined else rule
    lower = first_id = recent = None
    if previous.boundary is not None:
        boundary = _utc(previous.boundary)
        if at < boundary:
            raise ValueError("source clock moved backwards")
        try:
            lower = boundary - modified.overlap
        except OverflowError:
            lower = datetime.min.replace(tzinfo=UTC)
    if combined:
        first_id = _id_plan(
            previous.last_id, maximum, rule.ids.overlap_ids
        ).lower_inclusive
        # Include the recent window of each missed day, with no double visits.
        anchor = at.date().toordinal()
        if previous.through is not None:
            anchor = min(anchor, previous.through.toordinal() + 1)
        recent = date.fromordinal(max(1, anchor - rule.recent.days + 1))
    return ChangePlan(lower, at, first_id, maximum, recent)


def _validate(cur, combined):
    indexes = cur.execute(_VALIDATION).fetchall()
    if not any(
        precision in (-1, 6) and keys == "5 1 2" for precision, keys, _ in indexes
    ):
        raise UnsupportedSchemaError(
            "expected microsecond ModifiedAt and an index on ModifiedAt, ReferenceDate, AccountId"
        )
    if combined and not any(keys == "4" and unique for _, keys, unique in indexes):
        raise UnsupportedSchemaError("combined jobs require a unique EventId index")


def _read(cur, sql, params):
    return cur.execute(sql, params).fetchall()


def _summaries(cur, plan):
    start = plan.recent_start
    if start is None:
        return {}
    end = plan.upper_exclusive.date()
    count = (end - start).days + 1
    rows = _read(cur, _SUMMARIES, (start, count - 1, start, end))
    if len(rows) != count or any(
        row[0] != start + timedelta(days=i) for i, row in enumerate(rows)
    ):
        raise ValueError("incomplete date summaries")
    return {d: Summary(n, h) for d, n, h in rows}


def _query(plan, changed):
    # One scan of a table with a composite PK gives set union semantics even
    # when the same row qualifies through all three predicates.
    predicates = ['"ModifiedAt" < %s']
    params = [plan.upper_exclusive]
    if plan.lower_inclusive is not None:
        predicates[0] += ' AND "ModifiedAt" >= %s'
        params.append(plan.lower_inclusive)
    if plan.first_id is not None:
        predicates.append('"EventId" BETWEEN %s AND %s')
        params.extend([plan.first_id, plan.source_max])
    if changed:
        predicates.append('"ReferenceDate" = ANY(%s::date[])')
        params.append(sorted(changed))
    sql = (
        """SELECT "ReferenceDate","AccountId","BalanceCents","EventId","ModifiedAt"
           FROM public."AccountChange" WHERE ("""
        + ") OR (".join(predicates)
        + ''')
           ORDER BY "ModifiedAt","ReferenceDate","AccountId"'''
    )
    return sql, tuple(params)


def _pages(cur, sql, params):
    # The server cursor retains the sorted position across equal timestamps.
    with cur.connection.cursor(
        name="changes_" + uuid4().hex, row_factory=tuple_row
    ) as stream:
        stream.execute(sql, params)
        while rows := stream.fetchmany(_PAGE):
            yield rows


def _apply(store, cur, plan, previous):
    summaries = _summaries(cur, plan)
    saved = (
        store.summaries(plan.recent_start, plan.upper_exclusive.date())
        if summaries
        else {}
    )
    changed = {d for d, s in summaries.items() if s.count and s != saved.get(d)}
    counts = Counter()
    pages = payload = writes = 0
    last = None
    for rows in _pages(cur, *_query(plan, changed)):
        for day, account, cents, event, stamp in rows:
            if type(day) is not date:
                raise ValueError("invalid reference date")
            key = (_utc(stamp), day, _bigint(account))
            _bigint(cents)
            _bigint(event)
            if last is not None and key <= last:
                raise ValueError("unordered change page")
            last = key
            if day in changed:
                counts[day] += 1
        writes += store.upsert(rows)
        pages += 1
        payload += len(rows)
    if any(counts[d] != summaries[d].count for d in changed):
        raise ValueError("partial date payload")
    last_id = previous.last_id
    if plan.source_max is not None and (last_id is None or plan.source_max > last_id):
        last_id = plan.source_max
    through = plan.upper_exclusive.date() if summaries else None
    store.finish(Progress(plan.upper_exclusive, last_id, through), summaries)
    return ChangeResult(plan, last_id, len(summaries), payload, writes, pages)


def run_changes(source, target, policy, job_id, source_id, as_of, rebootstrap, preview):
    rule = policy.refresh
    combined = isinstance(rule, Combined)
    modified = rule.modified if combined else rule
    if (policy.table, policy.key, modified.column) != (
        "AccountChange",
        ("ReferenceDate", "AccountId"),
        "ModifiedAt",
    ):
        raise ValueError("unsupported AccountChange mapping")
    if combined and (rule.ids.column, rule.recent.column) != (
        "EventId",
        "ReferenceDate",
    ):
        raise ValueError("expected EventId and ReferenceDate signals")
    if type(rebootstrap) is not bool:
        raise ValueError("rebootstrap must be a boolean")
    if as_of is not None:
        _utc(as_of)
    with (
        _destination(target, preview) as db,
        table_snapshot(source, "AccountChange") as (cur, database, clock),
    ):
        for name, value in (
            ("job_id", job_id),
            ("source_id", source_id),
            ("database", database),
        ):
            if _require_run_identity(value, name) != value:
                raise ValueError("ambiguous source or job identity")
        scope = (job_id, source_id, database, _MAPPING, policy.to_json())
        _validate(cur, combined)
        maximum = None
        if combined:
            ((maximum,),) = _read(
                cur, 'SELECT max("EventId") FROM public."AccountChange"', ()
            )
        if db is not None:
            db.execute("SET TimeZone='UTC'")
        with _transaction(db) if db is not None else nullcontext():
            store = ChangeStore(db) if db is not None else None
            previous = (
                store.prepare(scope, rebootstrap, preview) if store else Progress()
            )
            plan = _plan(rule, previous, clock if as_of is None else as_of, maximum)
            if preview:
                return plan
            return _apply(store, cur, plan, previous)
