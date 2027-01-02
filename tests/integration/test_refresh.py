"""Black-box date refresh and independent destination inspection."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import duckdb
import pytest
from examples.account_history import account_policy
from psycopg.pq import TransactionStatus

from tests.integration.history_cases import (
    BIG,
    DAY,
    FIRST,
    GAP,
    START,
    TODAY,
    expected,
    seed_history,
)
from tollipon import history, preview_table, refresh, sync_table
from tollipon.policies import TablePolicy
from tollipon.users import IdleSourceRequired, UnsupportedSchemaError

pytestmark = pytest.mark.integration
NOW = datetime(2027, 1, 14, 10, tzinfo=UTC)
MIN = timedelta(minutes=1)
POLICY = account_policy("AccountHistory", history_start=START)
JOB = {"job_id": "edge", "source_id": "ledger", "policy": POLICY}


def inspect(path):
    with duckdb.connect(str(path), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        rows = {
            (d, a): v
            for d, a, v in db.execute('SELECT * FROM "AccountHistory"').fetchall()
        }
        units = {
            d: (at, due, charged, n, h)
            for d, at, due, charged, n, h in db.execute(
                "SELECT * FROM tollipon.history_dates"
            ).fetchall()
        }
        window = db.execute(
            "SELECT completed_through FROM tollipon.history_binding"
        ).fetchone()[0]
        return rows, units, window


def test_preview_scope_replay_and_empty(pg_source, tmp_path, monkeypatch):
    pg = pg_source
    path = tmp_path / "edge.duckdb"
    data = expected()
    seed_history(pg, data)
    actual = refresh._read
    queries = []

    def observe(cur, sql, params):
        assert cur.execute("SHOW transaction_read_only").fetchone() == ("on",)
        assert cur.execute("SHOW transaction_isolation").fetchone() == (
            "repeatable read",
        )
        queries.append((sql, params))
        return actual(cur, sql, params)

    monkeypatch.setattr(refresh, "_read", observe)
    plan = preview_table(pg, path, **JOB, as_of=NOW)
    assert plan.excluded_before == START and not path.exists()
    assert len(queries) == 1 and "min(" in queries[0][0]
    restored = TablePolicy.from_json(POLICY.to_json())
    result = sync_table(pg, path, **(JOB | {"policy": restored}), as_of=NOW)
    assert (
        result.plan == plan and result.summary_rows == 43 and result.payload_rows == 148
    )
    for sql, params in queries:
        assert '"ReferenceDate" >= %s' in sql and params[-1] == START
        if "min(" not in sql:
            assert "= ANY(%s::date[])" in sql
            assert all(d >= START for d in params[0])
    assert any("sha256" in q[0] for q in queries)
    assert any('ORDER BY "ReferenceDate","AccountId"' in q[0] for q in queries)
    original, units, window = inspect(path)
    assert original == {k: v for k, v in data.items() if k[0] >= START}
    assert min(units) == START and units[GAP] == (NOW, NOW + 30 * DAY, False, 0, None)
    assert window == TODAY
    due = NOW + 15 * MIN
    before = path.read_bytes()
    assert preview_table(pg, path, **JOB, as_of=due).selected
    assert path.read_bytes() == before
    queries.clear()
    same = sync_table(pg, path, **JOB, as_of=due)
    assert same.payload_rows == same.rows_written == 0 and same.summary_rows == 8
    assert len(queries) == 2
    assert inspect(path)[1][TODAY][:2] == (due, due + 15 * MIN)
    pg.execute('DELETE FROM public."AccountHistory" WHERE "ReferenceDate"=%s', (TODAY,))
    pg.execute('INSERT INTO public."AccountHistory" VALUES (%s,%s,88)', (GAP, BIG))
    pg.commit()
    with pytest.raises(ValueError, match="replay"):
        sync_table(pg, path, **JOB, replay=START - DAY, as_of=due)
    manual = sync_table(pg, path, **JOB, replay=GAP, as_of=NOW + DAY)
    assert manual.completed_through == TODAY and manual.payload_rows == 1
    rows, after, window = inspect(path)
    assert rows == original | {(GAP, BIG): 88}
    assert after[START] == units[START] and after[TODAY][-1] is not None
    assert window == TODAY
    emptied = sync_table(pg, path, **JOB, as_of=NOW + DAY)
    assert emptied.emptied == (TODAY,)
    assert inspect(path)[1][TODAY][-2:] == (0, None)
    assert inspect(path)[0] == rows
    assert pg.info.transaction_status == TransactionStatus.IDLE


def test_empty_cutoff_then_expansion(pg_source, tmp_path):
    pg = pg_source
    path = tmp_path / "empty.duckdb"
    data = {(START - DAY, BIG): 1}
    seed_history(pg, data)
    sync_table(pg, path, **JOB, as_of=NOW)
    assert inspect(path) == ({}, {}, TODAY)
    pg.execute(
        'INSERT INTO public."AccountHistory" VALUES (%s,%s,2),(%s,%s,3)',
        (START, BIG, FIRST, BIG),
    )
    pg.commit()
    sync_table(pg, path, **JOB, as_of=NOW + DAY)
    assert inspect(path)[0] == {(START, BIG): 2}
    full = JOB | {"policy": account_policy("AccountHistory")}
    with pytest.raises(ValueError, match="rebootstrap"):
        sync_table(pg, path, **full, as_of=NOW + DAY)
    expanded = sync_table(pg, path, **full, as_of=NOW + DAY, rebootstrap=True)
    assert expanded.plan.excluded_before is None
    assert inspect(path)[0] == data | {(START, BIG): 2, (FIRST, BIG): 3}


def test_source_snapshot_and_validation(pg_handle, tmp_path, monkeypatch):
    pg = pg_handle.connection
    path = tmp_path / "edge.duckdb"
    seed_history(pg, {(TODAY, BIG): 1})
    pg.execute("SELECT 1")
    with pytest.raises(IdleSourceRequired):
        preview_table(pg, path, **JOB)
    pg.rollback()
    original = refresh._summaries

    def mutate(cur, plan):
        result = original(cur, plan)
        with pg_handle.connect() as other:
            other.execute('UPDATE public."AccountHistory" SET "BalanceCents"=99')
        return result

    with monkeypatch.context() as m:
        m.setattr(refresh, "_summaries", mutate)
        sync_table(pg, path, **JOB, as_of=NOW)
    assert inspect(path)[0] == {(TODAY, BIG): 1}
    sync_table(pg, path, **JOB, as_of=NOW + 15 * MIN)
    assert inspect(path)[0] == {(TODAY, BIG): 99}
    pg.execute(
        'ALTER TABLE public."AccountHistory" ALTER COLUMN "BalanceCents" TYPE DOUBLE PRECISION'
    )
    pg.commit()
    with pytest.raises(UnsupportedSchemaError):
        sync_table(pg, path, **JOB, as_of=NOW + DAY)
    assert pg.info.transaction_status == TransactionStatus.IDLE


def test_interrupted_summary_and_seed(pg_source, tmp_path, monkeypatch):
    pg = pg_source
    path = tmp_path / "edge.duckdb"
    data = expected()
    seed_history(pg, data)
    read = refresh._read

    def truncate(cur, sql, params):
        result = read(cur, sql, params)
        return result[:-1] if "sha256" in sql else result

    with monkeypatch.context() as m, pytest.raises(ValueError, match="enumeration"):
        m.setattr(refresh, "_read", truncate)
        sync_table(pg, path, **JOB, as_of=NOW)
    assert inspect(path) == ({}, {}, None)
    tx = history._transaction
    failed = 0

    @contextmanager
    def before(db):
        nonlocal failed
        with tx(db):
            yield
            failed += 1
            if failed == 3:
                raise OSError("before commit")

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(history, "_transaction", before)
        sync_table(pg, path, **JOB, as_of=NOW)
    rows, units, window = inspect(path)
    assert window is None and len(units) == 1 and min(units) >= START
    assert rows == {k: v for k, v in data.items() if k[0] in units}
    retry = sync_table(pg, path, **JOB, as_of=NOW)
    assert retry.summary_rows == 42
    assert inspect(path)[0] == {k: v for k, v in data.items() if k[0] >= START}

    @contextmanager
    def after(db):
        with tx(db):
            yield
            charged = db.execute(
                "SELECT count(*) FROM tollipon.history_dates WHERE charged"
            ).fetchone()[0]
        if charged:
            raise OSError("ack lost")

    with monkeypatch.context() as m, pytest.raises(OSError):
        m.setattr(history, "_transaction", after)
        sync_table(pg, path, **JOB, as_of=NOW + DAY)
    rows, units, window = inspect(path)
    assert window == TODAY
    charged = [d for d, u in units.items() if u[2]]
    assert len(charged) == 1 and units[charged[0]][0] == NOW + DAY
    retry = sync_table(pg, path, **JOB, as_of=NOW + DAY)
    assert retry.plan.history_used == 1 and charged[0] not in {
        x.day for x in retry.plan.selected
    }
    assert inspect(path)[0] == rows and inspect(path)[2] == TODAY + DAY


def test_freshness_evidence(pg_source, tmp_path, capsys):
    from tests.integration.freshness import compare

    report = compare(pg_source, tmp_path)
    phases = report["phases"]
    with capsys.disabled():
        print("T023 versions", report["versions"], flush=True)
        print(
            "T023 unchanged scans",
            {k: v["scans"] for k, v in phases["unchanged"].items()},
            flush=True,
        )
        for phase, items in phases.items():
            print(
                "T023",
                phase,
                "blocks/payload/summaries/ms/stale/missing",
                " ".join(
                    f"{name}="
                    + "/".join(
                        str(stats.get(key, 0))
                        for key in (
                            "logical_blocks",
                            "payload_rows",
                            "summary_rows",
                            "elapsed_ms",
                            "stale",
                            "missing",
                        )
                    )
                    for name, stats in items.items()
                ),
                flush=True,
            )
    assert phases["seed"]["selected"]["writes"] == 2552
    assert phases["seed"]["limited"]["writes"] == 148
    assert phases["unchanged"]["selected"]["writes"] == 0
    assert phases["unchanged"]["selected"]["summary_rows"] == 8
    assert phases["clustered"]["selected"]["writes"] == 4
    assert phases["scattered"]["selected"]["stale"] == 2
    assert phases["backdated"]["selected"]["missing"] == 1
    assert phases["excluded"]["limited"]["excluded_rows"] == 2405
    assert phases["large_gap"]["selected"]["old_correction_stale"]
    assert phases["large_gap"]["limited"]["stale"] == 0
    assert phases["historical_replay"]["selected"]["stale"] == 0


def test_seed_groups_resume_after_lost_ack(pg_source, tmp_path, monkeypatch):
    data = expected()
    seed_history(pg_source, data)
    path = tmp_path / "batched.duckdb"
    reference = tmp_path / "one.duckdb"
    baseline = sync_table(pg_source, reference, **JOB, as_of=NOW)
    assert baseline.date_commits == 43
    transaction = history._transaction

    @contextmanager
    def lose_first_group(db):
        with transaction(db):
            yield
        if (
            db.execute("SELECT count(*) FROM tollipon.history_dates").fetchone()[0]
            == 32
        ):
            raise OSError("lost ack")

    with monkeypatch.context() as m, pytest.raises(OSError, match="lost ack"):
        m.setattr(history, "_transaction", lose_first_group)
        sync_table(pg_source, path, **JOB, as_of=NOW, seed_batch_days=32)
    rows, units, window = inspect(path)
    assert len(units) == 32 and window is None
    assert rows == {k: v for k, v in data.items() if k[0] in units}
    resumed = sync_table(pg_source, path, **JOB, as_of=NOW, seed_batch_days=7)
    assert resumed.summary_rows == 11 and resumed.date_commits == 2
    assert resumed.rows_written + len(rows) == baseline.rows_written
    assert inspect(path) == inspect(reference)
    unchanged = sync_table(
        pg_source, path, **JOB, as_of=NOW + 15 * MIN, seed_batch_days=32
    )
    assert unchanged.rows_written == 0 and unchanged.date_commits == 8
