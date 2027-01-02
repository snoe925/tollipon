"""Exercise the public policy and file store without requiring PostgreSQL."""

import json
from contextlib import contextmanager
from types import SimpleNamespace

import duckdb
import pytest
from psycopg.pq import TransactionStatus

from tollipon import events, preview_table, sync_table
from tollipon.policies import InsertsOnly, TablePolicy
from tollipon.users import ManagedDestinationError, UnsupportedSchemaError, sync_users

MIN = -(2**63)
MAX = 2**63 - 1
SOURCE = SimpleNamespace(
    info=SimpleNamespace(transaction_status=TransactionStatus.IDLE)
)


def policy(n=0):
    return TablePolicy(
        "LedgerEvent", ("EventId",), InsertsOnly("EventId", overlap_ids=n)
    )


JOB = {"policy": policy(2), "job_id": "events", "source_id": "local"}


@pytest.mark.parametrize("n", [-1, True, 1.0, None, 2**64 + 1])
def test_invalid_overlap(n):
    with pytest.raises(ValueError):
        policy(n)
    obj = json.loads(policy().to_json())
    obj["refresh"]["overlap_ids"] = n
    with pytest.raises(ValueError):
        TablePolicy.from_json(json.dumps(obj))


def test_json_roundtrip():
    for n in (0, 1, 2, 2**53 + 1, 2**64):
        assert TablePolicy.from_json(policy(n).to_json()) == policy(n)
    obj = json.loads(policy().to_json())
    del obj["refresh"]["overlap_ids"]
    assert TablePolicy.from_json(json.dumps(obj)) == policy()
    obj["refresh"]["tiers"] = []
    with pytest.raises(ValueError):
        TablePolicy.from_json(json.dumps(obj))


@pytest.mark.parametrize(
    "previous,upper,n,lower",
    [
        (None, None, 0, None),
        (None, MIN, 0, MIN),
        (MIN, MIN, 2, MIN),
        (MAX, MAX, 0, None),
        (MAX, MAX, 1, MAX),
        (MAX, MAX, 2**64, MIN),
        (102, 102, 0, None),
        (102, 102, 1, 102),
        (102, 102, 2, 101),
        (102, 101, 2, 101),
        (102, 100, 2, None),
        (102, 200, 2, 101),
        (2**53 + 1, MAX, 0, 2**53 + 2),
    ],
)
def test_inclusive_bounds(previous, upper, n, lower):
    assert events._plan(previous, upper, n).lower_inclusive == lower


@pytest.fixture
def ledger(monkeypatch):
    rows = {}

    class Cursor:
        def execute(self, sql):
            assert 'max("EventId")' in sql
            return self

        def fetchone(self):
            return (max(rows, default=None),)

    @contextmanager
    def snapshot(source, table):
        assert table == "LedgerEvent"
        yield Cursor(), "fixture", None

    def page(cur, lo, hi):
        return sorted((k, v) for k, v in rows.items() if lo <= k <= hi)[:2]

    monkeypatch.setattr(events, "table_snapshot", snapshot)
    monkeypatch.setattr(events, "_page", page)
    return rows


def state(path):
    with duckdb.connect(str(path), read_only=True) as db:
        rows = db.execute('SELECT * FROM "LedgerEvent" ORDER BY 1').fetchall()
        saved = db.execute("SELECT last_id FROM tollipon.event_binding").fetchone()[0]
        return rows, saved


def test_empty_scope_and_target_max(ledger, tmp_path):
    path = tmp_path / "events.duckdb"
    assert preview_table(SOURCE, path, **JOB).source_max is None
    assert not path.exists()
    assert sync_table(SOURCE, path, **JOB).saved_id is None
    assert state(path) == ([], None)
    with duckdb.connect(str(path)) as db:
        db.execute('INSERT INTO "LedgerEvent" VALUES (?,?)', [MAX, -1])
    ledger.update({MIN: MAX, 102: 42})
    result = sync_table(SOURCE, path, **JOB)
    assert result.saved_id == 102 and result.rows_written == 2
    before = path.read_bytes()
    ledger.update({101: 17, 102: -2, 103: 0, 99: 7})
    plan = preview_table(SOURCE, path, **JOB)
    assert path.read_bytes() == before
    assert plan.lower_inclusive == 101 and plan.source_max == 103
    result = sync_table(SOURCE, path, **JOB)
    assert result.plan == plan and result.payload_rows == 3 and result.rows_written == 2
    assert state(path) == ([(MIN, MAX), (101, 17), (102, 42), (103, 0), (MAX, -1)], 103)
    ledger.clear()
    assert sync_table(SOURCE, path, **JOB).saved_id == 103
    with pytest.raises(ManagedDestinationError):
        sync_users(SOURCE, path)


@pytest.mark.parametrize(
    "change", [{"source_id": "other"}, {"job_id": "other"}, {"policy": policy(10)}]
)
def test_change_needs_explicit_reset(ledger, tmp_path, change):
    path = tmp_path / "events.duckdb"
    ledger[102] = 1
    sync_table(SOURCE, path, **JOB)
    ledger.update({101: 2, 102: 3, 99: 0})
    for func in (preview_table, sync_table):
        with pytest.raises(ValueError, match="rebootstrap"):
            func(SOURCE, path, **(JOB | change))
    assert state(path) == ([(102, 1)], 102)
    sync_table(SOURCE, path, **(JOB | change), rebootstrap=True)
    assert state(path) == ([(99, 0), (101, 2), (102, 1)], 102)


@pytest.mark.parametrize("lost_ack", [False, True])
def test_commit_failure_and_reopen(ledger, tmp_path, monkeypatch, lost_ack):
    path = tmp_path / "events.duckdb"
    ledger[5] = 101
    sync_table(SOURCE, path, **JOB)
    ledger.update({6: 202, 7: 303, MAX: MIN})
    tx = events._transaction

    @contextmanager
    def interrupt(db):
        with tx(db):
            yield
            if not lost_ack:
                raise OSError("before commit")
        raise OSError("after commit")

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(events, "_transaction", interrupt)
        sync_table(SOURCE, path, **JOB)
    final = sorted(ledger.items()), MAX
    assert state(path) == (final if lost_ack else ([(5, 101)], 5))
    result = sync_table(SOURCE, path, **JOB)
    assert result.rows_written == (0 if lost_ack else 3)
    assert state(path) == final


def test_restore_and_incompatible_target(ledger, tmp_path):
    path = tmp_path / "events.duckdb"
    ledger.update({1: 7, 100: 9})
    sync_table(SOURCE, path, **JOB)
    with duckdb.connect(str(path)) as db:
        db.execute('DROP TABLE "LedgerEvent"')
    assert sync_table(SOURCE, path, **JOB).rows_written == 2
    with duckdb.connect(str(path)) as db:
        db.execute('ALTER TABLE "LedgerEvent" ALTER COLUMN "AmountCents" TYPE DOUBLE')
    with pytest.raises(UnsupportedSchemaError):
        sync_table(SOURCE, path, **JOB)


@pytest.mark.parametrize(
    "kwargs", [{"replay": 1}, {"as_of": 1}, {"seed_batch_days": 4}]
)
def test_reject_date_arguments(tmp_path, kwargs):
    path = tmp_path / "absent.duckdb"
    with pytest.raises(ValueError, match="date options"):
        sync_table(SOURCE, path, **JOB, **kwargs)
    assert not path.exists()


def test_full_signed_overlap_and_file_alias(ledger, tmp_path):
    path = tmp_path / "tollipon.duckdb"
    args = JOB | {"policy": policy(2**64)}
    ledger[MAX] = MIN
    sync_table(SOURCE, path, **args)
    ledger[MIN] = MAX
    retry = sync_table(SOURCE, path, **args)
    assert retry.plan.lower_inclusive == MIN and retry.rows_written == 1
    assert retry.saved_id == MAX and retry.payload_rows == 2


def test_lost_final_page_fails_closed(ledger, tmp_path, monkeypatch):
    path = tmp_path / "edge.duckdb"
    ledger[4] = 9
    sync_table(SOURCE, path, **JOB)
    ledger[10] = 90
    monkeypatch.setattr(
        events, "_page", lambda cur, lo, hi: [(4, 9), (5, 70)] if lo < 5 else []
    )
    with pytest.raises(ValueError, match="maximum"):
        sync_table(SOURCE, path, **JOB)
    assert state(path) == ([(4, 9)], 4)
