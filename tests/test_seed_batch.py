"""Bounded initial-copy transactions with independent file inspection."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import duckdb
import pytest
from examples.account_history import account_policy

from tollipon import history, refresh, sync_table
from tollipon.history import Summary, history_writer

AT = datetime(2027, 1, 14, 10, tzinfo=UTC)
D = AT.date()
FIRST = D - timedelta(days=42)
JOB = {
    "policy": account_policy("AccountHistory"),
    "job_id": "edge",
    "source_id": "local",
    "database": "fixture",
    "as_of": AT,
    "source_min": FIRST,
    "source_max": D,
}
ONE = Summary(1, bytes(range(32)))
EMPTY = Summary(0, None)


def unit(d):
    if d == FIRST:
        return (d, EMPTY, ())
    return (d, ONE, ((d, 2**53 + 1, -42),))


def read(path):
    with duckdb.connect(str(path), read_only=True) as db:
        rows = db.execute('SELECT * FROM "AccountHistory" ORDER BY 1,2').fetchall()
        checks = db.execute(
            "SELECT * FROM tollipon.history_dates ORDER BY 1"
        ).fetchall()
        window = db.execute(
            "SELECT completed_through FROM tollipon.history_binding"
        ).fetchone()[0]
        return rows, checks, window


@pytest.mark.parametrize("bad", [0, -1, 33, True, 2.5, None])
def test_invalid_size_before_open(tmp_path, bad):
    path = tmp_path / "absent.duckdb"
    with pytest.raises(ValueError, match="seed_batch_days"):
        sync_table(
            None,
            path,
            policy=JOB["policy"],
            job_id="edge",
            source_id="local",
            seed_batch_days=bad,
        )
    assert not path.exists()


def test_invalid_group_does_not_write_prefix(tmp_path):
    path = tmp_path / "edge.duckdb"
    with history_writer(path) as writer:
        writer.start(**JOB)
        for group in [
            (),
            (unit(D), unit(D)),
            (unit(D), (FIRST, ONE, ())),
            tuple(unit(D - timedelta(days=i)) for i in range(33)),
        ]:
            with pytest.raises(ValueError):
                writer.apply_batch(group)
    assert read(path) == ([], [], None)


@pytest.mark.parametrize("lost_ack", [False, True])
def test_failed_group_reopen(tmp_path, monkeypatch, lost_ack):
    path = tmp_path / "edge.duckdb"
    transaction = history._transaction

    @contextmanager
    def interrupt(db):
        with transaction(db):
            yield
            if not lost_ack:
                raise OSError("before commit")
        raise OSError("after commit")

    with history_writer(path) as writer:
        days = [x.day for x in writer.start(**JOB).selected]
        writer.apply_batch(tuple(map(unit, days[:32])))
        with monkeypatch.context() as m, pytest.raises(OSError):
            m.setattr(history, "_transaction", interrupt)
            writer.apply_batch(tuple(map(unit, days[32:])))
    rows, checks, window = read(path)
    durable = days if lost_ack else days[:32]
    assert rows == sorted(row for d in durable for row in unit(d)[2])
    assert [r[0] for r in checks] == sorted(durable)
    assert window == (D if lost_ack else None)
    with history_writer(path) as writer:
        retry = writer.start(**JOB)
        assert [x.day for x in retry.selected] == ([] if lost_ack else days[32:])
        for item in retry.selected:
            writer.apply(*unit(item.day))
    rows, checks, window = read(path)
    assert window == D and len(rows) == 42 and len(checks) == 43
    assert checks[0][-2:] == (0, None)
    assert all(r[1] == AT and not r[3] and r[4:] == (1, ONE.digest) for r in checks[1:])


@pytest.mark.parametrize("width", [1, 3, 17, 32])
def test_batch_count_and_equivalence(tmp_path, monkeypatch, width):
    def source(cur, sql, params):
        if "sha256" in sql:
            return [(d, unit(d)[1].count, unit(d)[1].digest) for d in params[0]]
        return [row for d in params[0] for row in unit(d)[2]]

    monkeypatch.setattr(refresh, "_read", source)
    path = tmp_path / "edge.duckdb"
    with history_writer(path) as writer:
        plan = writer.start(**JOB)
        run = refresh._apply(None, writer, plan, width)
        assert run.date_commits == (43 + width - 1) // width
        assert run.summary_rows == 43 and run.rows_written == 42
    with history_writer(path) as writer:
        later = writer.start(**(JOB | {"as_of": AT + timedelta(minutes=15)}))
        with pytest.raises(ValueError):
            writer.apply_batch(tuple((x.day, ONE, ()) for x in later.selected))
        run = refresh._apply(None, writer, later, width)
        assert run.date_commits == 8 and run.rows_written == 0
    rows, checks, window = read(path)
    assert window == D and len(rows) == 42 and len(checks) == 43
    assert all(
        check[2] == check[1] + JOB["policy"].refresh.tier_for((D - check[0]).days).every
        for check in checks
    )


def test_crossover_reports_observed_interval_or_no_bracket():
    from tests.integration.crossover import crossover

    cases = [
        {"rows": i * 100, "refresh_ms": r, "copy_ms": 10}
        for i, r in enumerate([11, 9, 10, 7, 6], 1)
    ]
    assert crossover(cases) == {
        "last_full_win_or_tie": 300,
        "first_sustained_refresh_win": 400,
    }
    assert crossover(cases[:3]) == {"no_sustained_win_through": 300}
    assert crossover(cases[-2:]) == {"first_faster_at_or_below": 400}
    with pytest.raises(ValueError):
        crossover(cases[::-1])
