"""Account-history oracle and PostgreSQL controls, independent of Tollipon."""

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

DAY = timedelta(days=1)
TODAY = date(2027, 1, 14)
FIRST = TODAY - 729 * DAY
START = TODAY - 42 * DAY
GAP = START + 5 * DAY
BIG = 2**53 + 1
SEED = 1729
COLUMNS = """(
    "ReferenceDate" DATE NOT NULL,
    "AccountId" BIGINT NOT NULL,
    "BalanceCents" BIGINT NOT NULL,
    PRIMARY KEY ("ReferenceDate", "AccountId")
)"""
FULL = 'SELECT * FROM public."AccountHistory" ORDER BY 1, 2'
SUMMARY = """
SELECT "ReferenceDate", count(*),
       sha256(string_agg(int4send("ReferenceDate" - DATE '2000-01-01') || int8send("AccountId")
                         || int8send("BalanceCents"), ''::bytea ORDER BY "AccountId"))
FROM public."AccountHistory" GROUP BY 1 ORDER BY 1
"""


def expected(scale=1):
    """Exact integer cents, alternating volumes and a deliberate calendar gap."""
    if scale < 1:
        raise ValueError("scale must be positive")
    return {
        (day, account): SEED + offset * 100 - index
        for offset in range(730)
        if (day := FIRST + offset * DAY) != GAP
        for index, account in enumerate([BIG, -7, *range(scale * (1 + offset % 2))])
    }


def seed_history(pg, rows):
    pg.execute('CREATE TABLE public."AccountHistory" ' + COLUMNS)
    with (
        pg.cursor() as cur,
        cur.copy('COPY public."AccountHistory" FROM STDIN') as copy,
    ):
        for (day, account), cents in rows.items():
            copy.write_row((day, account, cents))
    pg.execute('ANALYZE public."AccountHistory"')
    pg.commit()


def controls(pg, path):
    """Count transfer separately from the additional EXPLAIN ANALYZE passes."""
    stats = {}
    with pg.transaction():
        pg.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        for label, sql in (("full", FULL), ("summaries", SUMMARY)):
            rows = pg.execute(sql).fetchall()
            plan = pg.execute(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql
            ).fetchone()[0][0]["Plan"]
            stats[label] = {
                "rows_transferred": len(rows),
                "shared_reads": plan["Shared Read Blocks"],
                "shared_hits": plan["Shared Hit Blocks"],
                "plan": plan,
            }
            if label == "full":
                with duckdb.connect(str(path)) as db:
                    db.execute('CREATE TABLE "AccountHistory" ' + COLUMNS)
                    if rows:
                        db.execute(
                            'INSERT INTO "AccountHistory" SELECT unnest(?::DATE[]), unnest(?::BIGINT[]), unnest(?::BIGINT[])',
                            list(zip(*rows)),
                        )
            else:
                summaries = rows
    return stats, summaries


if __name__ == "__main__":
    from tests.integration.conftest import postgres_container

    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", type=int, default=100)
    scale = parser.parse_args().scale
    data = expected(scale)
    with TemporaryDirectory() as tmp, postgres_container() as handle:
        seed_history(handle.connection, data)
        stats, _ = controls(handle.connection, Path(tmp) / "control.duckdb")
        print(json.dumps(dict(seed=SEED, scale=scale, source_rows=len(data), **stats)))
