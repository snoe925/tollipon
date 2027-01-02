"""Independent AccountChange fixtures and destination audit."""

from datetime import UTC, datetime, timedelta

import duckdb

NOW = datetime(2027, 1, 14, 10, 0, 0, 123456, tzinfo=UTC)
TODAY = NOW.date()
US = timedelta(microseconds=1)
DAY = timedelta(days=1)
OLD = TODAY - 120 * DAY
BIG = 2**53 + 1
CREATE = """
CREATE TABLE public."AccountChange" (
 "ReferenceDate" DATE NOT NULL, "AccountId" BIGINT NOT NULL,
 "BalanceCents" BIGINT NOT NULL, "EventId" BIGINT NOT NULL UNIQUE,
 "ModifiedAt" TIMESTAMPTZ(6) NOT NULL DEFAULT statement_timestamp(),
 PRIMARY KEY ("ReferenceDate","AccountId")
)"""
INDEX = """CREATE INDEX changed_keys ON public."AccountChange" ("ModifiedAt","ReferenceDate","AccountId")"""
INSERT = 'INSERT INTO public."AccountChange" VALUES (%s,%s,%s,%s,%s)'


def seed(pg, rows):
    pg.execute(CREATE)
    pg.execute(INDEX)
    with (
        pg.cursor() as cur,
        cur.copy('COPY public."AccountChange" FROM STDIN') as stream,
    ):
        for row in rows:
            stream.write_row(row)
    pg.execute('ANALYZE public."AccountChange"')
    pg.commit()


def inspect(path):
    with duckdb.connect(str(path), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        rows = db.execute('SELECT * FROM "AccountChange" ORDER BY 1,2').fetchall()
        progress = db.execute(
            "SELECT boundary,last_id,completed_through FROM tollipon.change_binding"
        ).fetchone()
        checks = db.execute("SELECT * FROM tollipon.change_dates ORDER BY 1").fetchall()
        return rows, progress, checks
