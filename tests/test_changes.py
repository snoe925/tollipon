import json
from contextlib import contextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from psycopg.pq import TransactionStatus

from tests.integration.change_cases import BIG, DAY, NOW, OLD, TODAY, US, inspect
from tollipon import changes, preview_table, sync_table
from tollipon.policies import (
    ById,
    ByModified,
    Combined,
    InsertsOnly,
    RecentDates,
    TablePolicy,
)

MOD = ByModified("ModifiedAt", 2 * US)
RULE = Combined(
    modified=MOD,
    ids=ById("EventId", 3),
    recent=RecentDates("ReferenceDate", 2),
    on_conflict="upsert",
)
POLICY = TablePolicy("AccountChange", ("ReferenceDate", "AccountId"), RULE)
JOB = {"policy": POLICY, "job_id": "edge", "source_id": "pg"}
SOURCE = SimpleNamespace(
    info=SimpleNamespace(transaction_status=TransactionStatus.IDLE)
)


def test_policy():
    for rule in (
        MOD,
        RULE,
        ByModified("ModifiedAt", timedelta(days=200000, microseconds=5)),
    ):
        policy = TablePolicy(POLICY.table, POLICY.key, rule)
        assert TablePolicy.from_json(policy.to_json()) == policy
    args = {"modified": MOD, "ids": RULE.ids, "recent": RULE.recent}
    with pytest.raises(TypeError):
        Combined(**args)
    with pytest.raises(ValueError):
        Combined(**args, on_conflict="ignore")
    with pytest.raises(TypeError):
        Combined(**(args | {"ids": InsertsOnly("EventId")}), on_conflict="upsert")


@pytest.mark.parametrize(
    "part,key,value",
    [
        ("modified", "overlap_us", True),
        ("modified", "overlap_us", -1),
        ("modified", "overlap_us", 0.5),
        ("modified", "overlap_us", 2**100),
        ("ids", "kind", "inserts_only"),
        ("recent", "days", 0),
        ("ids", "overlap_ids", -1),
        ("recent", "extra", True),
    ],
)
def test_strict_json(part, key, value):
    obj = json.loads(POLICY.to_json())
    obj["refresh"][part][key] = value
    with pytest.raises(ValueError):
        TablePolicy.from_json(json.dumps(obj))


@pytest.fixture
def path(tmp_path, monkeypatch):
    @contextmanager
    def snapshot(source, table):
        assert table == "AccountChange"
        yield None, "fixture", NOW

    monkeypatch.setattr(changes, "table_snapshot", snapshot)
    monkeypatch.setattr(changes, "_validate", lambda *_: None)
    monkeypatch.setattr(changes, "_read", lambda *_: [(BIG,)])
    monkeypatch.setattr(
        changes,
        "_summaries",
        lambda *_: {
            TODAY - DAY: changes.Summary(0, None),
            TODAY: changes.Summary(1, bytes(32)),
        },
    )
    monkeypatch.setattr(
        changes,
        "_pages",
        lambda *_: iter(
            [[(OLD, 42, 10, 1, NOW - US)], [(TODAY, 42, 11, BIG, NOW - US)]]
        ),
    )
    return tmp_path / "edge.duckdb"


def test_preview_and_noop(path):
    plan = preview_table(SOURCE, path, **JOB)
    assert not path.exists()
    first = sync_table(SOURCE, path, **JOB)
    assert first.plan == plan and first.pages == 2 and first.rows_written == 2
    before = path.read_bytes()
    preview = preview_table(SOURCE, path, **JOB, as_of=NOW + US)
    assert before == path.read_bytes()
    assert preview.first_id == BIG - 2 and preview.lower_inclusive == NOW - 2 * US
    assert sync_table(SOURCE, path, **JOB, as_of=NOW + US).rows_written == 0
    rows, state, checks = inspect(path)
    assert rows == [(OLD, 42, 10, 1, NOW - US), (TODAY, 42, 11, BIG, NOW - US)]
    assert state == (NOW + US, BIG, TODAY)
    assert checks == [(TODAY - DAY, NOW + US, 0, None), (TODAY, NOW + US, 1, bytes(32))]
    with pytest.raises(ValueError, match="backwards"):
        sync_table(SOURCE, path, **JOB, as_of=NOW)
    with pytest.raises(ValueError, match="rebootstrap"):
        sync_table(SOURCE, path, **(JOB | {"job_id": "other"}), as_of=NOW + US)
    assert inspect(path) == (rows, state, checks)


@pytest.mark.parametrize("lost", [False, True])
def test_atomic_ack(path, monkeypatch, lost):
    sync_table(SOURCE, path, **JOB)
    old = inspect(path)
    tx = changes._transaction

    @contextmanager
    def interrupt(db):
        with tx(db):
            yield
            if not lost:
                raise OSError("before")
        raise OSError("after")

    monkeypatch.setattr(changes, "_read", lambda *_: [(BIG + 1,)])
    monkeypatch.setattr(
        changes,
        "_pages",
        lambda *_: iter([[(OLD, 42, 55, 1, NOW)], [(TODAY, BIG, 34, BIG + 1, NOW)]]),
    )
    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(changes, "_transaction", interrupt)
        sync_table(SOURCE, path, **JOB, as_of=NOW + US)
    if lost:
        rows, state, checks = inspect(path)
        assert rows[0][2] == 55 and len(rows) == 3
        assert state == (NOW + US, BIG + 1, TODAY)
        assert all(r[1] == NOW + US for r in checks)
    else:
        assert inspect(path) == old
    retry = sync_table(SOURCE, path, **JOB, as_of=NOW + US)
    assert retry.rows_written == (0 if lost else 2)


def test_incomplete_date_does_not_commit(path, monkeypatch):
    sync_table(SOURCE, path, **JOB)
    old = inspect(path)
    monkeypatch.setattr(
        changes, "_summaries", lambda *_: {TODAY: changes.Summary(2, b"x" * 32)}
    )
    with pytest.raises(ValueError, match="partial"):
        sync_table(SOURCE, path, **JOB, as_of=NOW + US)
    assert inspect(path) == old


def test_invalid_clock(path):
    with pytest.raises(ValueError, match="UTC"):
        sync_table(SOURCE, path, **JOB, as_of=datetime(2027, 1, 14))
    assert not path.exists()
