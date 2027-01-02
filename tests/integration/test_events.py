"""Real transaction ordering, snapshot stability, paging and recovery."""

import duckdb
import pytest
from psycopg.pq import TransactionStatus

from tollipon import events, preview_table, sync_table
from tollipon.policies import InsertsOnly, TablePolicy
from tollipon.users import UnsupportedSchemaError

pytestmark = pytest.mark.integration
CREATE = 'CREATE TABLE public."LedgerEvent" ("EventId" BIGINT PRIMARY KEY,"AmountCents" BIGINT NOT NULL)'
INSERT = 'INSERT INTO public."LedgerEvent" VALUES (%s,%s)'


def job(width):
    return {
        "policy": TablePolicy(
            "LedgerEvent", ("EventId",), InsertsOnly("EventId", width)
        ),
        "job_id": "edge",
        "source_id": "fixture",
    }


def inspect(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return (
            db.execute('SELECT * FROM main."LedgerEvent" ORDER BY 1').fetchall(),
            db.execute("SELECT last_id FROM tollipon.event_binding").fetchone()[0],
        )


def test_late_commit_and_gap(pg_handle, tmp_path):
    pg = pg_handle.connection
    pg.execute(CREATE)
    pg.commit()
    paths = {n: tmp_path / f"edge{n}.duckdb" for n in (0, 1, 2)}
    with pg_handle.connect() as late:
        late.execute(INSERT, (101, 700))
        pg.execute(INSERT, (102, 800))
        pg.commit()
        for width, path in paths.items():
            args = job(width)
            assert preview_table(pg, path, **args).source_max == 102
            assert not path.exists()
            assert sync_table(pg, path, **args).saved_id == 102
            assert inspect(path) == ([(102, 800)], 102)
    pg.execute('UPDATE public."LedgerEvent" SET "AmountCents"=-1 WHERE "EventId"=102')
    pg.execute(INSERT, (99, 500))
    pg.execute(INSERT, (200, 900))
    pg.commit()
    for width, path in paths.items():
        args = job(width)
        args["policy"] = TablePolicy.from_json(args["policy"].to_json())
        result = sync_table(pg, path, **args)
        assert (
            result.plan.lower_inclusive == 103 - width and result.plan.source_max == 200
        )
        assert result.rows_written == (2 if width == 2 else 1)
        assert (
            result.payload_rows == width + 1 and "Late inserts" in result.plan.warning
        )
        wanted = ([(101, 700)] if width == 2 else []) + [(102, 800), (200, 900)]
        assert inspect(path) == (wanted, 200)
        same = sync_table(pg, path, **args)
        assert same.rows_written == 0 and same.payload_rows == int(width > 0)
        assert inspect(path) == (wanted, 200)


def test_page_boundary_snapshot_and_rollback(pg_handle, tmp_path, monkeypatch):
    pg = pg_handle.connection
    pg.execute(CREATE)
    pg.commit()
    path = tmp_path / "events.duckdb"
    args = job(0)
    assert sync_table(pg, path, **args).saved_id is None
    lo, hi = -(2**63), 2**63 - 1
    expected = [(lo, hi), (-1, -2), (0, 0), (2**53 + 1, lo)]
    with pg.cursor() as cur:
        cur.executemany(INSERT, expected)
    pg.commit()
    monkeypatch.setattr(events, "_PAGE", 2)
    read = events._page
    bounds = []

    def fail(cur, lower, upper):
        bounds.append((lower, upper))
        if len(bounds) == 2:
            raise OSError("second page")
        return read(cur, lower, upper)

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(events, "_page", fail)
        sync_table(pg, path, **args)
    assert bounds == [(lo, 2**53 + 1), (0, 2**53 + 1)]
    assert inspect(path) == ([], None)
    assert pg.info.transaction_status == TransactionStatus.IDLE

    def concurrent(cur, lower, upper):
        if lower == lo:
            with pg_handle.connect() as other:
                other.execute(INSERT, (hi, 1))
                other.execute(
                    'UPDATE public."LedgerEvent" SET "AmountCents"=7 WHERE "EventId"=0'
                )
        return read(cur, lower, upper)

    with monkeypatch.context() as m:
        m.setattr(events, "_page", concurrent)
        result = sync_table(pg, path, **args)
    assert result.rows_written == 4 and inspect(path) == (expected, 2**53 + 1)
    assert sync_table(pg, path, **args).rows_written == 1
    assert inspect(path) == (expected + [(hi, 1)], hi)
    assert sync_table(pg, path, **args).payload_rows == 0
    pg.execute(
        'ALTER TABLE public."LedgerEvent" ALTER COLUMN "AmountCents" TYPE DOUBLE PRECISION'
    )
    pg.commit()
    with pytest.raises(UnsupportedSchemaError):
        sync_table(pg, path, **args)
