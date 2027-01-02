"""DuckDB data and independent progress for the AccountChange mapping."""

from dataclasses import dataclass
from datetime import date, datetime

from .checkpoints import _local_catalog, _qualify
from .history import Summary
from .users import UnsupportedSchemaError


@dataclass(frozen=True)
class Progress:
    boundary: datetime | None = None
    last_id: int | None = None
    through: date | None = None


class ChangeStore:
    """All writes join the caller's transaction, including scope changes."""

    def __init__(self, db):
        self.db = db
        catalog = _local_catalog(db)
        self.table = _qualify(catalog, "main", "AccountChange")
        self.schema = _qualify(catalog, "tollipon")
        self.binding = self.schema + ".change_binding"
        self.dates = self.schema + ".change_dates"

    def _validate(self):
        columns = self.db.execute(f"DESCRIBE {self.table}").fetchall()
        pk = self.db.execute("""SELECT constraint_column_names FROM duckdb_constraints()
          WHERE database_name=current_database() AND lower(schema_name)='main'
          AND lower(table_name)='accountchange' AND constraint_type='PRIMARY KEY'""").fetchall()
        if [c[:3] for c in columns] != [
            ("ReferenceDate", "DATE", "NO"),
            ("AccountId", "BIGINT", "NO"),
            ("BalanceCents", "BIGINT", "NO"),
            ("EventId", "BIGINT", "NO"),
            ("ModifiedAt", "TIMESTAMP WITH TIME ZONE", "NO"),
        ] or pk != [(["ReferenceDate", "AccountId"],)]:
            raise UnsupportedSchemaError("incompatible AccountChange destination")

    def prepare(self, scope, reset, preview):
        db = self.db
        existing = {
            (s.lower(), t.lower())
            for s, t in db.execute("""
             SELECT schema_name,table_name FROM duckdb_tables()
             WHERE database_name=current_database()""").fetchall()
        }
        present = ("main", "accountchange") in existing
        if present:
            self._validate()
        elif not preview:
            db.execute(f"""CREATE TABLE {self.table} (
                "ReferenceDate" DATE NOT NULL, "AccountId" BIGINT NOT NULL,
                "BalanceCents" BIGINT NOT NULL,"EventId" BIGINT NOT NULL,
                "ModifiedAt" TIMESTAMPTZ NOT NULL,PRIMARY KEY ("ReferenceDate","AccountId"))""")
        if ("tollipon", "change_binding") in existing and not reset:
            rows = db.execute(f"""SELECT job_id,source_id,source_database,mapping,policy,
                  boundary,last_id,completed_through FROM {self.binding}""").fetchall()
            if rows:
                if len(rows) != 1 or rows[0][:5] != scope:
                    raise ValueError("binding changed, explicit rebootstrap required")
                if present and ("tollipon", "change_dates") in existing:
                    return Progress(*rows[0][5:])
        if not preview:
            db.execute(f"CREATE SCHEMA IF NOT EXISTS {self.schema}")
            db.execute(f"""CREATE TABLE IF NOT EXISTS {self.binding} (
                 singleton BOOLEAN PRIMARY KEY CHECK(singleton),job_id VARCHAR NOT NULL,
                 source_id VARCHAR NOT NULL,source_database VARCHAR NOT NULL,
                 mapping VARCHAR NOT NULL,policy VARCHAR NOT NULL,
                 boundary TIMESTAMPTZ,last_id BIGINT,completed_through DATE)""")
            db.execute(f"""CREATE TABLE IF NOT EXISTS {self.dates} (
                 reference_date DATE PRIMARY KEY,checked_at TIMESTAMPTZ NOT NULL,
                 source_count BIGINT NOT NULL,source_sha256 BLOB)""")
            db.execute(f"DELETE FROM {self.dates}")
            db.execute(f"DELETE FROM {self.binding}")
            db.execute(
                f"INSERT INTO {self.binding} VALUES(true,?,?,?,?,?,NULL,NULL,NULL)",
                scope,
            )
        return Progress()

    def summaries(self, start, end):
        rows = self.db.execute(
            f"""SELECT reference_date,source_count,source_sha256
            FROM {self.dates} WHERE reference_date BETWEEN ? AND ?""",
            [start, end],
        ).fetchall()
        return {day: Summary(n, h) for day, n, h in rows}

    def upsert(self, rows):
        changed = self.db.execute(
            f"""
            INSERT INTO {self.table} AS dest
            SELECT unnest(?::DATE[]),unnest(?::BIGINT[]),unnest(?::BIGINT[]),
                   unnest(?::BIGINT[]),unnest(?::TIMESTAMPTZ[])
            ON CONFLICT ("ReferenceDate","AccountId") DO UPDATE
            SET "BalanceCents"=excluded."BalanceCents","EventId"=excluded."EventId",
                "ModifiedAt"=excluded."ModifiedAt"
            WHERE dest."BalanceCents"<>excluded."BalanceCents"
               OR dest."EventId"<>excluded."EventId"
               OR dest."ModifiedAt"<>excluded."ModifiedAt"
            RETURNING "AccountId" """,
            list(zip(*rows)),
        ).fetchall()
        return len(changed)

    def finish(self, progress, summaries):
        if summaries:
            self.db.execute(
                f"""INSERT OR REPLACE INTO {self.dates}
                SELECT unnest(?::DATE[]),?::TIMESTAMPTZ,unnest(?::BIGINT[]),unnest(?::BLOB[])""",
                [
                    list(summaries),
                    progress.boundary,
                    [s.count for s in summaries.values()],
                    [s.digest for s in summaries.values()],
                ],
            )
        self.db.execute(
            f"""UPDATE {self.binding}
            SET boundary=?,last_id=?,completed_through=?""",
            [progress.boundary, progress.last_id, progress.through],
        )
