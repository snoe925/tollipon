"""Public PostgreSQL to DuckDB discovery and recovery tests."""

from datetime import timedelta

import duckdb
import pytest
from examples.combined import change_policy
from psycopg.pq import TransactionStatus

from tests.integration.change_cases import (
    BIG,
    DAY,
    INDEX,
    INSERT,
    NOW,
    OLD,
    TODAY,
    US,
    inspect,
    seed,
)
from tollipon import changes, preview_table, sync_table
from tollipon.policies import ByModified, TablePolicy
from tollipon.users import UnsupportedSchemaError

pytestmark = pytest.mark.integration
JOB = {"policy": change_policy(), "job_id": "edge", "source_id": "fixture"}
BOTH = JOB | {"policy": change_policy(combined=True)}
HOUR = timedelta(hours=1)


def test_ties_exact_upper_long_outage_and_retry(pg_source, tmp_path, monkeypatch):
    pg = pg_source
    path = tmp_path / "edge.duckdb"
    tied = [
        (d, a, a * 2, i, NOW - US)
        for i, (d, a) in enumerate(
            [(OLD, -1), (OLD, 1), (OLD, BIG), (TODAY, -1), (TODAY, BIG)]
        )
    ]
    boundary = (TODAY, 2, 56, 10, NOW)
    seed(pg, [*tied, boundary])
    args = JOB | {
        "policy": TablePolicy(
            "AccountChange", ("ReferenceDate", "AccountId"), ByModified("ModifiedAt")
        )
    }
    monkeypatch.setattr(changes, "_PAGE", 2)
    first = sync_table(pg, path, **args, as_of=NOW)
    assert first.pages == 3 and first.payload_rows == first.rows_written == 5
    assert inspect(path) == (tied, (NOW, None, None), [])
    next_run = sync_table(pg, path, **args, as_of=NOW + US)
    assert next_run.payload_rows == 1 and next_run.plan.lower_inclusive == NOW
    assert inspect(path)[0] == sorted([*tied, boundary])
    pg.execute(
        'UPDATE public."AccountChange" SET "BalanceCents"=7,"ModifiedAt"=%s',
        (NOW + US,),
    )
    pg.commit()
    original = inspect(path)
    pages = changes._pages

    def fail(*args):
        for batch in pages(*args):
            yield batch
            raise OSError("page lost")

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(changes, "_pages", fail)
        sync_table(pg, path, **args, as_of=NOW + 365 * DAY)
    assert (
        pg.info.transaction_status == TransactionStatus.IDLE
        and inspect(path) == original
    )
    retry = sync_table(pg, path, **args, as_of=NOW + 365 * DAY)
    assert retry.pages == 3 and retry.rows_written == 6
    assert inspect(path)[0] == sorted(
        (d, a, 7, e, NOW + US) for d, a, _, e, _ in [*tied, boundary]
    )


def test_late_commits_and_frozen_view(pg_handle, tmp_path, monkeypatch):
    pg = pg_handle.connection
    path = tmp_path / "late.duckdb"
    seed(pg, [])
    inside = (OLD, 1, 4, 1, NOW - HOUR / 2)
    outside = (OLD, 2, 5, 2, NOW - HOUR / 2 - US)
    with pg_handle.connect() as late:
        late.execute(INSERT, inside)
        late.execute(INSERT, outside)
        assert sync_table(pg, path, **JOB, as_of=NOW).payload_rows == 0
    read = changes._pages
    concurrent = (OLD, 3, 6, 3, NOW + HOUR - US)

    def mutate(*args):
        with pg_handle.connect() as other:
            other.execute(INSERT, concurrent)
        yield from read(*args)

    with monkeypatch.context() as m:
        m.setattr(changes, "_pages", mutate)
        sync_table(pg, path, **JOB, as_of=NOW + HOUR)
    assert inspect(path)[0] == [inside]
    sync_table(pg, path, **JOB, as_of=NOW + 2 * HOUR)
    assert inspect(path)[0] == [inside, concurrent]


def test_three_signals_and_blind_spot(pg_source, tmp_path, monkeypatch):
    pg = pg_source
    path = tmp_path / "combined.duckdb"
    old = (OLD, 1, 100, 1, NOW - DAY)
    missed = (OLD, 2, 200, 2, NOW - DAY)
    recent = (TODAY, 1, 300, 3, NOW - DAY)
    anchor = (OLD, BIG, 0, 100, NOW - DAY)
    seed(pg, [old, missed, recent, anchor])
    preview = preview_table(pg, path, **BOTH, as_of=NOW)
    assert not path.exists()
    restored = TablePolicy.from_json(BOTH["policy"].to_json())
    first = sync_table(pg, path, **(BOTH | {"policy": restored}), as_of=NOW)
    assert first.plan == preview and first.rows_written == first.payload_rows == 4
    assert first.summary_rows == 8
    snapshot = inspect(path)
    assert len(snapshot[2]) == 8 and snapshot[2][-1][3] is not None
    assert all(h is None for _, _, _, h in snapshot[2][:-1])
    extra = (OLD, 777, 21, 777, NOW)
    with duckdb.connect(str(path)) as db:
        db.execute('INSERT INTO "AccountChange" VALUES (?,?,?,?,?)', extra)
    both = (TODAY, 2, 400, 101, NOW)
    backdated = (OLD, 3, 500, 102, NOW - DAY)
    pg.execute(INSERT, both)
    pg.execute(INSERT, backdated)
    pg.execute(
        'UPDATE public."AccountChange" SET "BalanceCents"=42,"ModifiedAt"=%s WHERE "EventId"=1',
        (NOW,),
    )
    pg.execute(
        'UPDATE public."AccountChange" SET "BalanceCents"=99 WHERE "EventId" IN (2,3)'
    )
    pg.commit()
    before = inspect(path)
    finish = changes.ChangeStore.finish

    def fail(*args):
        finish(*args)
        raise OSError("before commit")

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(changes.ChangeStore, "finish", fail)
        sync_table(pg, path, **BOTH, as_of=NOW + HOUR)
    assert inspect(path) == before
    retry = sync_table(pg, path, **BOTH, as_of=NOW + HOUR)
    assert retry.payload_rows == 5 and retry.rows_written == 4
    rows, progress, checks = inspect(path)
    assert rows == sorted(
        [
            (OLD, 1, 42, 1, NOW),
            missed,
            (TODAY, 1, 99, 3, NOW - DAY),
            anchor,
            extra,
            both,
            backdated,
        ]
    )
    assert progress == (NOW + HOUR, 102, TODAY)
    assert (
        len(checks) == 8
        and checks[-1][2] == 2
        and checks[-1][-1] != snapshot[2][-1][-1]
    )
    assert OLD not in {r[0] for r in checks}
    assert sync_table(pg, path, **BOTH, as_of=NOW + HOUR).rows_written == 0
    pg.execute('DELETE FROM public."AccountChange" WHERE "ReferenceDate"=%s', (TODAY,))
    pg.commit()
    after = sync_table(pg, path, **BOTH, as_of=NOW + 2 * DAY)
    assert after.saved_id == 102 and after.summary_rows == 9
    rows2, _, checks2 = inspect(path)
    assert rows2 == rows
    assert next(row[2:] for row in checks2 if row[0] == TODAY) == (0, None)
    with pytest.raises(ValueError, match="rebootstrap"):
        sync_table(pg, path, **JOB, as_of=NOW + 2 * DAY)


def test_invalid_schema_never_advances(pg_source, tmp_path):
    pg = pg_source
    path = tmp_path / "scope.duckdb"
    seed(pg, [(TODAY, BIG, 900, 1, NOW - US)])
    sync_table(pg, path, **JOB, as_of=NOW)
    before = inspect(path)
    for command in [
        "DROP INDEX public.changed_keys",
        INDEX
        + '; ALTER TABLE public."AccountChange" ALTER COLUMN "ModifiedAt" TYPE TIMESTAMPTZ(3)',
        'ALTER TABLE public."AccountChange" ALTER COLUMN "ModifiedAt" TYPE TIMESTAMPTZ(6), ALTER COLUMN "ModifiedAt" DROP NOT NULL; UPDATE public."AccountChange" SET "ModifiedAt"=NULL',
    ]:
        pg.execute(command)
        pg.commit()
        with pytest.raises(UnsupportedSchemaError):
            sync_table(pg, path, **JOB, as_of=NOW + DAY)
        assert inspect(path) == before


def test_source_maintained_timestamp(pg_source, tmp_path):
    pg = pg_source
    path = tmp_path / "trigger.duckdb"
    seed(pg, [])
    pg.execute("""
       CREATE FUNCTION public.touch_balance() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN
          NEW."ModifiedAt" := statement_timestamp();
          RETURN NEW;
       END;
       $$""")
    pg.execute("""CREATE TRIGGER balance_time BEFORE UPDATE ON public."AccountChange"
       FOR EACH ROW EXECUTE FUNCTION public.touch_balance()""")
    pg.execute(
        """INSERT INTO public."AccountChange"
      ("ReferenceDate","AccountId","BalanceCents","EventId") VALUES (%s,1,10,1)""",
        (OLD,),
    )
    pg.commit()
    sync_table(pg, path, **JOB)
    updated = pg.execute(
        'UPDATE public."AccountChange" SET "BalanceCents"=14 RETURNING *'
    ).fetchone()
    pg.commit()
    sync_table(pg, path, **JOB)
    assert inspect(path)[0] == [updated]
