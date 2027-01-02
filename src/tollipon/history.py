"""Destination half of one AccountHistory run. The reader owns the source snapshot."""

from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path

import duckdb

from .checkpoints import _local_catalog, _qualify
from .planner import Checked, Coverage, DateCheck, DatePlan, plan_dates
from .policies import TablePolicy
from .users import (
    _canonical_destination_path,
    _hold_destination_writer,
    _open_destination,
    _require_run_identity,
)

_KEY = ("ReferenceDate", "AccountId")
_MAPPING = "public.AccountHistory->main.AccountHistory/date-i64-i64/pg-send-v1"
type Row = tuple[date, int, int]


@dataclass(frozen=True)
class Summary:
    count: int
    digest: bytes | None

    def __post_init__(self):
        if type(self.count) is not int or self.count < 0:
            raise ValueError("invalid source count")
        if self.count == 0:
            if self.digest is not None:
                raise ValueError("empty dates have no digest")
        elif type(self.digest) is not bytes or len(self.digest) != 32:
            raise ValueError("expected a SHA-256 digest")


@contextmanager
def history_writer(path: Path):
    """Acquire before opening the reader. Close the reader before leaving."""
    path = _canonical_destination_path(path)
    with _hold_destination_writer(path), _open_destination(path) as db:
        db.execute("SET TimeZone='UTC'")
        yield HistoryWriter(db)


@contextmanager
def _transaction(db):
    db.begin()
    try:
        yield
        db.commit()
    except BaseException:
        try:
            db.rollback()
        except duckdb.TransactionException:
            # Commit may have succeeded. Never retry on this connection.
            pass
        raise


def _scope(policy, job_id, source_id, database, rebootstrap):
    if (
        policy.table != "AccountHistory"
        or policy.key != _KEY
        or policy.refresh.column != _KEY[0]
    ):
        raise ValueError("unsupported account history mapping")
    if type(rebootstrap) is not bool:
        raise ValueError("rebootstrap must be a boolean")
    identity = tuple(
        _require_run_identity(value, name)
        for name, value in (
            ("job_id", job_id),
            ("source_id", source_id),
            ("database", database),
        )
    )
    if identity != (job_id, source_id, database):
        raise ValueError("ambiguous identity with surrounding whitespace")
    return (*identity, _MAPPING, policy.to_json())


def preview_history(
    path,
    policy,
    *,
    job_id,
    source_id,
    database,
    as_of,
    source_min,
    source_max,
    rebootstrap=False,
    replay=None,
):
    """Never create an absent file or migrate metadata during preview."""
    path = _canonical_destination_path(path)
    if not path.exists():
        _scope(policy, job_id, source_id, database, rebootstrap)
        if replay is not None:
            raise ValueError("replay requires a completed seed")
        return plan_dates(
            policy, as_of=as_of, source_min=source_min, source_max=source_max
        )
    with duckdb.connect(str(path), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        return HistoryWriter(db).start(
            policy,
            job_id=job_id,
            source_id=source_id,
            database=database,
            as_of=as_of,
            source_min=source_min,
            source_max=source_max,
            rebootstrap=rebootstrap,
            replay=replay,
            preview=True,
        )


class HistoryWriter:
    """One plan per owner. Reopen after an error or uncertain commit."""

    def __init__(self, db: duckdb.DuckDBPyConnection):
        self._db = db
        catalog = _local_catalog(db)
        self._target = _qualify(catalog, "main", "AccountHistory")
        self._schema = _qualify(catalog, "tollipon")
        self._binding = self._schema + ".history_binding"
        self._units = self._schema + ".history_dates"
        self._started = False
        self._pending = {}
        self._saved = {}

    def start(
        self,
        policy: TablePolicy,
        *,
        job_id: str,
        source_id: str,
        database: str,
        as_of: datetime,
        source_min: date | None,
        source_max: date | None,
        rebootstrap: bool = False,
        preview: bool = False,
        replay: date | None = None,
    ) -> DatePlan:
        if self._started:
            raise RuntimeError("reopen for a new plan")
        self._started = True
        scope = _scope(policy, job_id, source_id, database, rebootstrap)
        db = self._db
        with _transaction(db):
            previous, saved = self._prepare(scope, rebootstrap, preview)
            checks = {}
            for day, at, deadline, charged, count, digest in saved:
                if day in checks or deadline != _deadline(policy, day, at):
                    raise ValueError("invalid date metadata")
                checks[day] = Checked(at, charged)
                self._saved[day] = Summary(count, digest)
            plan = plan_dates(
                policy,
                as_of=as_of,
                source_min=source_min,
                source_max=source_max,
                coverage=Coverage(policy, previous, checks),
            )
            self._previous = previous
            self._manual = replay is not None
            if replay is not None:
                if previous is None:
                    raise ValueError("replay requires a completed seed")
                if (
                    type(replay) is not date
                    or replay > as_of.date()
                    or (plan.excluded_before and replay < plan.excluded_before)
                ):
                    raise ValueError("replay outside policy")
                old = checks.get(replay)
                # Manual replay never spends or refunds today's automatic quota.
                charged = bool(old and old.charged and old.at.date() == as_of.date())
                plan = replace(
                    plan,
                    selected=(DateCheck(replay, "manual", charged=charged),),
                    deferred=(),
                    excluded=(),
                    history_remaining=max(
                        0,
                        (policy.refresh.history_dates_per_day or 0) - plan.history_used,
                    ),
                )
            if not preview and not plan.selected:
                self._complete(plan)
        self._policy = policy
        self._plan = plan
        self._pending = {item.day: item for item in plan.selected}
        return plan

    def _prepare(self, scope, reset, preview):
        db = self._db
        tables = {
            (s.lower(), t.lower())
            for s, t in db.execute("""
            SELECT schema_name,table_name FROM duckdb_tables()
            WHERE database_name=current_database()
        """).fetchall()
        }
        if not preview:
            db.execute(f"CREATE SCHEMA IF NOT EXISTS {self._schema}")
            db.execute(f"""CREATE TABLE IF NOT EXISTS {self._target} (
                "ReferenceDate" DATE NOT NULL, "AccountId" BIGINT NOT NULL,
                "BalanceCents" BIGINT NOT NULL, PRIMARY KEY ("ReferenceDate","AccountId"))""")
        if not preview or ("main", "accounthistory") in tables:
            self._validate_target()
        if preview and ("tollipon", "history_binding") not in tables:
            return None, []
        if not preview:
            db.execute(f"""CREATE TABLE IF NOT EXISTS {self._binding} (
                singleton BOOLEAN PRIMARY KEY CHECK(singleton),
                job_id VARCHAR NOT NULL, source_id VARCHAR NOT NULL, source_database VARCHAR NOT NULL,
                mapping VARCHAR NOT NULL, policy VARCHAR NOT NULL, completed_through DATE)""")
            db.execute(f"""CREATE TABLE IF NOT EXISTS {self._units} (
                reference_date DATE PRIMARY KEY, checked_at TIMESTAMPTZ NOT NULL,
                next_deadline TIMESTAMPTZ, charged BOOLEAN NOT NULL,
                source_count BIGINT NOT NULL, source_sha256 BLOB,
                CHECK ((source_count=0 AND source_sha256 IS NULL) OR
                       (source_count>0 AND source_sha256 IS NOT NULL AND octet_length(source_sha256)=32)))""")
        bindings = db.execute(
            f"SELECT job_id,source_id,source_database,mapping,policy,completed_through FROM {self._binding}"
        ).fetchall()
        if bindings and not reset:
            if len(bindings) != 1 or bindings[0][:5] != scope:
                raise ValueError("binding changed, explicit rebootstrap required")
            if {("main", "accounthistory"), ("tollipon", "history_dates")} <= tables:
                return bindings[0][-1], db.execute(
                    f"SELECT * FROM {self._units}"
                ).fetchall()
        if preview:
            return None, []
        db.execute(f"DELETE FROM {self._units}")
        db.execute(f"DELETE FROM {self._binding}")
        db.execute(f"INSERT INTO {self._binding} VALUES (true,?,?,?,?,?,NULL)", scope)
        return None, []

    def _validate_target(self):
        db = self._db
        columns = db.execute(f"DESCRIBE {self._target}").fetchall()
        pk = db.execute("""SELECT constraint_column_names FROM duckdb_constraints()
            WHERE database_name=current_database() AND lower(schema_name)='main'
            AND lower(table_name)='accounthistory' AND constraint_type='PRIMARY KEY'""").fetchall()
        if [c[:3] for c in columns] != [
            ("ReferenceDate", "DATE", "NO"),
            ("AccountId", "BIGINT", "NO"),
            ("BalanceCents", "BIGINT", "NO"),
        ] or pk != [(list(_KEY),)]:
            raise ValueError("incompatible AccountHistory destination")

    def _complete(self, plan):
        self._db.execute(
            f"UPDATE {self._binding} SET completed_through=?", [plan.as_of.date()]
        )

    @property
    def completed_through(self):
        if self._manual or self._pending:
            return self._previous
        return self._plan.as_of.date()

    def saved(self, day: date) -> Summary | None:
        """None means never examined. Summary(0, None) means confirmed empty."""
        return self._saved.get(day)

    def apply(self, day: date, summary: Summary, rows: tuple[Row, ...] = ()) -> None:
        """Supply the complete payload only for changed, populated dates."""
        self.apply_batch(((day, summary, rows),))

    def _validate_unit(self, day, summary, rows):
        if day not in self._pending:
            raise ValueError("date is outside pending work")
        if type(summary) is not Summary:
            raise TypeError("explicit source summary required")
        required = 0 if summary == self.saved(day) else summary.count
        if type(rows) is not tuple or len(rows) != required:
            raise ValueError("payload count mismatch")
        seen = set()
        for d, account, cents in rows:
            if type(d) is not date or d != day or account in seen:
                raise ValueError("duplicate or out-of-unit key")
            if any(
                type(x) is not int or not -(2**63) <= x < 2**63
                for x in (account, cents)
            ):
                raise ValueError("expected signed BIGINT")
            seen.add(account)
        at = self._plan.as_of
        return (
            day,
            at,
            _deadline(self._policy, day, at),
            self._pending[day].charged,
            summary.count,
            summary.digest,
        )

    def apply_batch(self, units: tuple[tuple[date, Summary, tuple[Row, ...]], ...]):
        """Commit complete dates together. Only bootstrap may group multiple dates."""
        if (
            not units
            or len(units) > 32
            or (len(units) > 1 and not self._plan.bootstrap)
        ):
            raise ValueError("expected one refresh date or up to 32 seed dates")
        if len({day for day, _, _ in units}) != len(units):
            raise ValueError("duplicate date in batch")
        metadata = [self._validate_unit(*unit) for unit in units]
        rows = [row for _, _, payload in units for row in payload]
        try:
            with _transaction(self._db):
                if rows:
                    self._db.execute(
                        f"""INSERT INTO {self._target}
                       SELECT unnest(?::DATE[]), unnest(?::BIGINT[]), unnest(?::BIGINT[])
                       ON CONFLICT ("ReferenceDate","AccountId") DO UPDATE
                       SET "BalanceCents"=excluded."BalanceCents" """,
                        list(zip(*rows)),
                    )
                if len(units) == 1:
                    self._db.execute(
                        f"INSERT OR REPLACE INTO {self._units} VALUES (?,?,?,?,?,?)",
                        metadata[0],
                    )
                else:
                    self._db.execute(
                        f"""INSERT INTO {self._units}
                        SELECT unnest(?::DATE[]), unnest(?::TIMESTAMPTZ[]),
                               unnest(?::TIMESTAMPTZ[]), unnest(?::BOOLEAN[]),
                               unnest(?::BIGINT[]), unnest(?::BLOB[])""",
                        list(zip(*metadata)),
                    )
                if len(self._pending) == len(units) and not self._manual:
                    self._complete(self._plan)
        except BaseException:
            self._pending.clear()
            raise
        for day, summary, _ in units:
            del self._pending[day]
            self._saved[day] = summary


def _deadline(policy, day, at):
    every = policy.refresh.tier_for((at.date() - day).days).every
    return at + every if every else None
