"""One-way insert-only copy of LedgerEvent, ordered by signed BIGINT EventId."""

from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import duckdb

from .checkpoints import _local_catalog, _qualify
from .history import _transaction
from .snapshot import table_snapshot
from .users import (
    UnsupportedSchemaError,
    _canonical_destination_path,
    _hold_destination_writer,
    _open_destination,
    _require_run_identity,
)

_MIN = -(2**63)
_MAX = 2**63 - 1
_PAGE = 4096
_MAPPING = "public.LedgerEvent->main.LedgerEvent/i64-i64/v1"
_READ = """
SELECT "EventId", "AmountCents" FROM public."LedgerEvent"
WHERE "EventId" BETWEEN %s AND %s ORDER BY "EventId" LIMIT %s
"""


@dataclass(frozen=True, slots=True)
class InsertPlan:
    previous_id: int | None
    source_max: int | None
    lower_inclusive: int | None
    overlap_ids: int
    warning: str = (
        "Existing keys keep their values. Late inserts below the overlap can be missed."
    )


@dataclass(frozen=True, slots=True)
class InsertResult:
    plan: InsertPlan
    saved_id: int | None
    payload_rows: int
    rows_written: int


def _bigint(value):
    if type(value) is not int or not _MIN <= value <= _MAX:
        raise ValueError("expected signed BIGINT")
    return value


def _plan(previous, upper, overlap):
    lower = _MIN if previous is None else max(_MIN, _bigint(previous) + 1 - overlap)
    if upper is None or lower > _bigint(upper):
        lower = None
    return InsertPlan(previous, upper, lower, overlap)


@contextmanager
def _destination(path: Path, preview: bool):
    path = _canonical_destination_path(path)
    if preview:
        if not path.exists():
            yield None
        else:
            with duckdb.connect(str(path), read_only=True) as db:
                yield db
    else:
        with _hold_destination_writer(path), _open_destination(path) as db:
            yield db


def _prepare(db, table, binding, scope, reset, preview):
    existing = {
        (s.lower(), t.lower())
        for s, t in db.execute("""
        SELECT schema_name,table_name FROM duckdb_tables()
        WHERE database_name=current_database()
    """).fetchall()
    }
    present = ("main", "ledgerevent") in existing
    if present:
        columns = db.execute(f"DESCRIBE {table}").fetchall()
        keys = db.execute("""SELECT constraint_column_names FROM duckdb_constraints()
             WHERE database_name=current_database() AND lower(schema_name)='main'
             AND lower(table_name)='ledgerevent' AND constraint_type='PRIMARY KEY'""").fetchall()
        if [c[:3] for c in columns] != [
            ("EventId", "BIGINT", "NO"),
            ("AmountCents", "BIGINT", "NO"),
        ] or keys != [(["EventId"],)]:
            raise UnsupportedSchemaError("incompatible LedgerEvent destination")
    elif not preview:
        db.execute(
            f'CREATE TABLE {table} ("EventId" BIGINT PRIMARY KEY, "AmountCents" BIGINT NOT NULL)'
        )
    if ("tollipon", "event_binding") in existing:
        rows = db.execute(
            f"SELECT job_id,source_id,source_database,mapping,policy,last_id FROM {binding}"
        ).fetchall()
        if rows and not reset:
            if len(rows) != 1 or rows[0][:-1] != scope:
                raise ValueError("binding changed, explicit rebootstrap required")
            if present:
                return rows[0][-1]
    if not preview:
        db.execute(
            f"CREATE SCHEMA IF NOT EXISTS {_qualify(_local_catalog(db), 'tollipon')}"
        )
        db.execute(f"""CREATE TABLE IF NOT EXISTS {binding} (
             singleton BOOLEAN PRIMARY KEY CHECK(singleton), job_id VARCHAR NOT NULL,
             source_id VARCHAR NOT NULL, source_database VARCHAR NOT NULL,
             mapping VARCHAR NOT NULL, policy VARCHAR NOT NULL,last_id BIGINT)""")
        db.execute(f"DELETE FROM {binding}")
        db.execute(f"INSERT INTO {binding} VALUES (true,?,?,?,?,?,NULL)", scope)
    return None


def _page(cur, lower, upper):
    return cur.execute(_READ, (lower, upper, _PAGE)).fetchall()


def _apply(db, table, binding, cur, plan):
    lower, upper = plan.lower_inclusive, plan.source_max
    fetched = written = 0
    saved = plan.previous_id
    while lower is not None:
        rows = _page(cur, lower, upper)
        if not rows:
            raise ValueError("source page did not reach frozen maximum")
        for event_id, cents in rows:
            if not lower <= _bigint(event_id) <= upper:
                raise ValueError("unordered or out-of-bounds event")
            _bigint(cents)
            lower = event_id + 1
        fetched += len(rows)
        inserted = db.execute(
            f"""INSERT INTO {table}
            SELECT unnest(?::BIGINT[]),unnest(?::BIGINT[])
            ON CONFLICT ("EventId") DO NOTHING RETURNING "EventId" """,
            list(zip(*rows)),
        ).fetchall()
        written += len(inserted)
        if lower > upper:
            break
    if upper is not None and (saved is None or upper > saved):
        db.execute(f"UPDATE {binding} SET last_id=?", [upper])
        saved = upper
    return InsertResult(plan, saved, fetched, written)


def run_events(source, target, policy, job_id, source_id, rebootstrap, preview):
    if (policy.table, policy.key, policy.refresh.column) != (
        "LedgerEvent",
        ("EventId",),
        "EventId",
    ):
        raise ValueError("expected LedgerEvent keyed by EventId")
    if type(rebootstrap) is not bool:
        raise ValueError("rebootstrap must be a boolean")
    with (
        _destination(target, preview) as db,
        table_snapshot(source, "LedgerEvent") as (cur, database, _),
    ):
        for name, value in (
            ("job_id", job_id),
            ("source_id", source_id),
            ("database", database),
        ):
            if _require_run_identity(value, name) != value:
                raise ValueError("ambiguous identity with surrounding whitespace")
        scope = (job_id, source_id, database, _MAPPING, policy.to_json())
        upper = cur.execute(
            'SELECT max("EventId") FROM public."LedgerEvent"'
        ).fetchone()[0]
        if db is None:
            return _plan(None, upper, policy.refresh.overlap_ids)
        catalog = _local_catalog(db)
        table = _qualify(catalog, "main", "LedgerEvent")
        binding = _qualify(catalog, "tollipon", "event_binding")
        with _transaction(db):
            previous = _prepare(db, table, binding, scope, rebootstrap, preview)
            plan = _plan(previous, upper, policy.refresh.overlap_ids)
            if preview:
                return plan
            return _apply(db, table, binding, cur, plan)
