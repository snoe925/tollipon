"""Reopen the destination to observe durable progress independently."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import duckdb
import pytest
from examples.account_history import account_policy
from psycopg.pq import TransactionStatus

from tollipon import history, users
from tollipon.history import Summary, history_writer

NOW = datetime(2027, 1, 14, 10, tzinfo=UTC)
D = NOW.date()
DAY = timedelta(days=1)
OLD = D - DAY
BIG = 2**53 + 1
POLICY = account_policy("AccountHistory", history_start=OLD)
ONE = Summary(1, b"a" * 32)
EMPTY = Summary(0, None)
ROW = (D, BIG, 15)


@pytest.fixture
def path(tmp_path):
    return tmp_path / "tollipon.duckdb"


def start(w, **kwargs):
    args = {
        "policy": POLICY,
        "job_id": "job",
        "source_id": "logical",
        "database": "test",
        "as_of": NOW,
        "source_min": OLD - 10 * DAY,
        "source_max": D,
    }
    return w.start(**(args | kwargs))


def state(path):
    with duckdb.connect(str(path), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        return (
            db.execute('SELECT * FROM main."AccountHistory" ORDER BY 1,2').fetchall(),
            db.execute(
                "SELECT * FROM tollipon.tollipon.history_dates ORDER BY 1"
            ).fetchall(),
            db.execute(
                "SELECT completed_through FROM tollipon.tollipon.history_binding"
            ).fetchone()[0],
        )


def seed(path):
    with history_writer(path) as w:
        assert [x.day for x in start(w).selected] == [OLD, D]
        w.apply(OLD, ONE, ((OLD, BIG, -1),))
        w.apply(D, ONE, (ROW,))


def test_empty_limited_binding(path):
    with history_writer(path) as w:
        assert not start(w, source_max=OLD - DAY).selected
    assert state(path) == ([], [], D)
    with history_writer(path) as w:
        plan = start(w, source_max=OLD)
        assert not plan.bootstrap
        assert [x.day for x in plan.selected] == [OLD, D]
        assert w.saved(OLD - DAY) is None
        with pytest.raises(ValueError):
            w.apply(OLD - DAY, EMPTY)


@pytest.mark.parametrize(
    "change",
    [
        {"policy": account_policy("AccountHistory", history_start=OLD - DAY)},
        {"policy": account_policy("AccountHistory", history_start=D)},
        {"policy": account_policy("AccountHistory")},
        {"policy": account_policy("AccountHistory", minutes=3, history_start=OLD)},
        {"database": "other"},
        {"source_id": "two"},
        {"job_id": "other"},
    ],
)
def test_scope_change(path, change):
    seed(path)
    original = state(path)
    with history_writer(path) as w, pytest.raises(ValueError, match="rebootstrap"):
        start(w, **change)
    assert state(path) == original
    with history_writer(path) as w:
        assert start(w, rebootstrap=True, **change).bootstrap
    assert state(path) == (original[0], [], None)
    with history_writer(path) as w, pytest.raises(ValueError, match="rebootstrap"):
        start(w)


def test_partial_seed_replay_then_empty_and_unchanged(path):
    with history_writer(path) as w:
        start(w)
        w.apply(D, ONE, (ROW,))
    assert state(path) == (
        [ROW],
        [(D, NOW, NOW + timedelta(minutes=15), False, 1, ONE.digest)],
        None,
    )
    with history_writer(path) as w:
        assert [x.day for x in start(w).selected] == [OLD]
        w.apply(OLD, ONE, ((OLD, BIG, -1),))
    future = NOW + timedelta(minutes=15)
    with history_writer(path) as w:
        start(w, as_of=future)
        assert w.saved(OLD) == ONE
        w.apply(OLD, ONE)
        w.apply(D, EMPTY)
    rows, units, through = state(path)
    assert rows == [(OLD, BIG, -1), ROW]
    assert units == [
        (OLD, future, future + timedelta(minutes=15), False, 1, ONE.digest),
        (D, future, future + timedelta(minutes=15), False, 0, None),
    ]
    assert through == D


@pytest.mark.parametrize(
    "summary,rows",
    [
        (ONE, ()),
        (EMPTY, (ROW,)),
        (ONE, ((OLD, BIG, 0),)),
        (Summary(2, b"x" * 32), (ROW, ROW)),
        (ONE, ((D, BIG, 1.0),)),
        (ONE, ((D, BIG, 2**63),)),
    ],
)
def test_refuse_partial_or_lossy_date(path, summary, rows):
    with history_writer(path) as w:
        start(w)
        with pytest.raises(ValueError):
            w.apply(D, summary, rows)
    assert state(path) == ([], [], None)


def test_interrupted_window_and_quota(path):
    rule = replace(POLICY.refresh, history_dates_per_day=1)
    policy = replace(POLICY, refresh=rule)
    with history_writer(path) as w:
        start(w, policy=policy)
        w.apply(OLD, ONE, ((OLD, BIG, 42),))
        w.apply(D, ONE, (ROW,))
    later = NOW + 40 * DAY
    with history_writer(path) as w:
        plan = start(w, policy=policy, as_of=later)
        assert plan.deferred
        (chosen,) = [x.day for x in plan.selected if x.charged]
        w.apply(chosen, EMPTY)
    rows, units, through = state(path)
    assert through == D
    assert sum(u[3] for u in units) == 1
    assert rows == [(OLD, BIG, 42), ROW]
    with history_writer(path) as w:
        again = start(w, policy=policy, as_of=later)
        assert again.history_used == 1 and again.history_remaining == 0
        assert again.selected == tuple(x for x in plan.selected if not x.charged)
        for x in again.selected:
            w.apply(x.day, EMPTY)
    assert state(path)[2] == later.date()
    with history_writer(path) as w:
        assert not start(w, policy=policy, as_of=later).selected


@pytest.mark.parametrize("lost_ack", [True, False])
def test_commit_boundary(path, monkeypatch, lost_ack):
    seed(path)
    original = state(path)
    transaction = history._transaction

    @contextmanager
    def interrupt(db):
        with transaction(db):
            yield
            if not lost_ack:
                raise OSError("before commit")
        raise OSError("after commit")

    later = NOW + timedelta(hours=1)
    updated = (D, BIG, 99)
    with history_writer(path) as w:
        start(w, as_of=later)
        with monkeypatch.context() as m:
            m.setattr(history, "_transaction", interrupt)
            with pytest.raises(OSError):
                w.apply(D, Summary(1, b"b" * 32), (updated,))
    persisted = state(path)
    if lost_ack:
        assert persisted[0][-1] == updated
        assert persisted[1][-1][1] == later
        assert persisted[1][-1][-1] == b"b" * 32
    else:
        assert persisted == original
    with history_writer(path) as w:
        assert [x.day for x in start(w, as_of=later).selected] == (
            [OLD] if lost_ack else [OLD, D]
        )


@pytest.mark.parametrize(
    "table",
    [
        'main."AccountHistory"',
        "tollipon.tollipon.history_dates",
        "tollipon.tollipon.history_binding",
    ],
)
def test_missing_state_forces_seed(path, table):
    seed(path)
    with duckdb.connect(str(path)) as db:
        db.execute(f"DROP TABLE {table}")
    with history_writer(path) as w:
        plan = start(w)
        assert plan.bootstrap and len(plan.selected) == 2


def test_ownership_and_baseline(path):
    source = SimpleNamespace(
        info=SimpleNamespace(transaction_status=TransactionStatus.IDLE)
    )
    with history_writer(path) as w:
        start(w)
        with pytest.raises(users.DestinationWriterBusy):
            users.sync_users(source, path)
        with pytest.raises(users.DestinationWriterBusy), history_writer(path):
            pass
    with pytest.raises(users.ManagedDestinationError):
        users.sync_users(source, path)
    assert state(path) == ([], [], None)


def test_rollback_restores_last_quota_slot_and_window(path, monkeypatch):
    seed(path)
    later = NOW + 54 * DAY
    with history_writer(path) as w:
        plan = start(w, as_of=later)
        for item in plan.selected[:-1]:
            w.apply(item.day, EMPTY)
        last = plan.selected[-1]
        assert last.charged

    before = state(path)
    assert before[2] == D
    assert sum(x[3] for x in before[1]) == 24

    def fail_after_payload(plan):
        raise OSError("window commit failed")

    with history_writer(path) as w:
        retry = start(w, as_of=later)
        assert retry.selected == (last,)
        monkeypatch.setattr(w, "_complete", fail_after_payload)
        row = (last.day, BIG, 789)
        with pytest.raises(OSError):
            w.apply(last.day, Summary(1, b"c" * 32), (row,))
    assert state(path) == before
    with history_writer(path) as w:
        retry = start(w, as_of=later)
        assert retry.history_used == 24 and retry.selected == (last,)
        w.apply(last.day, Summary(1, b"c" * 32), (row,))
    rows, units, through = state(path)
    assert row in rows and through == later.date()
    assert sum(x[3] for x in units) == 25


def test_unmanaged_baseline_and_writer_spy(tmp_path, monkeypatch):
    from tests.integration.test_user_writes import WriterSpy
    from tests.integration.user_cases import SEED

    path = tmp_path / "plain.duckdb"
    source = SimpleNamespace(
        info=SimpleNamespace(transaction_status=TransactionStatus.IDLE)
    )
    monkeypatch.setattr(users, "_read_source_rows", lambda _: sorted(SEED))
    spy = WriterSpy(users._write_user_rows)
    monkeypatch.setattr(users.duckdb, "connect", spy.wrap_connect(duckdb.connect))
    assert users.sync_users(source, path).inserted == 4
    assert users.sync_users(source, path).unchanged == 4
    assert not spy.unexpected_mutations()


def test_preview_and_manual_replay_preserve_automatic_quota(path):
    seed(path)
    later = NOW + 54 * DAY
    with history_writer(path) as w:
        plan = start(w, as_of=later)
        day = next(item.day for item in plan.selected if item.charged)
        w.apply(day, EMPTY)
    before = path.read_bytes()
    args = {
        "job_id": "job",
        "source_id": "logical",
        "database": "test",
        "as_of": later,
        "source_min": OLD,
        "source_max": D,
    }
    replay = history.preview_history(path, POLICY, **args, replay=day)
    assert path.read_bytes() == before
    assert replay.history_used == 1 and replay.history_remaining == 24
    with history_writer(path) as w:
        assert w.start(POLICY, **args, replay=day) == replay
        w.apply(day, ONE, ((day, BIG, 7),))
    again = history.preview_history(path, POLICY, **args)
    assert again.history_used == 1
    assert day not in {item.day for item in again.selected}
    assert state(path)[2] == D


def test_preview_does_not_create_progress_on_an_unmanaged_file(path):
    args = {
        "job_id": "job",
        "source_id": "logical",
        "database": "test",
        "as_of": NOW,
        "source_min": OLD,
        "source_max": D,
    }
    plan = history.preview_history(path, POLICY, **args)
    assert plan.bootstrap and not path.exists()
    with duckdb.connect(str(path)) as db:
        db.execute("CREATE TABLE other(id INTEGER)")
    before = path.read_bytes()
    assert history.preview_history(path, POLICY, **args) == plan
    assert path.read_bytes() == before
