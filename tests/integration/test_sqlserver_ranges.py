"""SQL Server byte vectors and live PostgreSQL transaction checks."""

from collections import defaultdict
from contextlib import nullcontext
from hashlib import sha256
from struct import pack
from unittest.mock import MagicMock

import pytest

from tests.integration.sqlserver_user_cases import (
    AFTER_CHANGE,
    SEED,
    delete_user,
    mutate,
    seed,
    source_rows,
    source_text_bytes,
    utf16le,
)
from tollipon import sqlserver_ranges as ranges
from tollipon.sqlserver_users import sync_sqlserver_users
from tollipon.users import ManagedDestinationError, RangeSyncResult

pytestmark = pytest.mark.integration


def _field(value):
    if value is None:
        return b"\x00"
    raw = utf16le(value)
    return b"\x01" + pack(">q", len(raw)) + raw


def _expected(rows):
    buckets = defaultdict(list)
    for key, email, name, active in sorted(rows):
        data = pack(">Bq", 1, key) + _field(email) + _field(name) + bytes([active])
        buckets[key // 10000].append(sha256(data).hexdigest().upper().encode("ascii"))
    return [
        (k, sha256(b"".join(v)).digest(), len(v)) for k, v in sorted(buckets.items())
    ]


def _state(pg):
    with pg.connect() as db:
        return (
            db.execute(
                'SELECT id,email,display_name,active FROM public."user" ORDER BY id'
            ).fetchall(),
            db.execute(
                "SELECT range_id,source_sha256,source_count FROM tollipon.sqlserver_ranges ORDER BY range_id"
            ).fetchall(),
            db.execute("SELECT * FROM tollipon.sqlserver_binding").fetchall(),
        )


def _run(factory, pg, source_id="fixture"):
    return ranges.sync_sqlserver_user_ranges(
        factory, pg.connect, job_id="edge", source_id=source_id
    )


def _fail_after_save(monkeypatch):
    save = ranges._save

    def fault(*args):
        save(*args)
        raise OSError("after checkpoint")

    monkeypatch.setattr(ranges, "_save", fault)


def test_postgres_range_transaction(pg_handle, monkeypatch):
    """Use a scripted TDS result set so default CI exercises the real target."""
    rows = list(SEED)
    calls = []
    cur = MagicMock()

    def execute(sql, bounds=None):
        if sql == ranges.SUMMARY_SQL:
            expected = _expected(rows)
            cur.fetchall.return_value = [
                (k, h, n, n, len(expected)) for k, h, n in expected
            ] or [(None, None, None, None, 0)]
        else:
            assert "WHERE id BETWEEN %s AND %s" in sql
            calls.append(bounds)
            cur.fetchall.return_value = [
                (k, e, d, a, utf16le(e), None if d is None else utf16le(d))
                for k, e, d, a in sorted(rows)
                if bounds[0] <= k <= bounds[1]
            ]

    cur.execute.side_effect = execute
    source = MagicMock()
    source.cursor.side_effect = lambda: nullcontext(cur)
    monkeypatch.setattr(
        ranges, "_snapshot", lambda factory: nullcontext((factory(), "db"))
    )

    def run(identity="fixture"):
        return _run(lambda: source, pg_handle, identity)

    assert run() == RangeSyncResult(0, 3, 0, 4)
    before = _state(pg_handle)
    assert before[:2] == (sorted(rows), _expected(rows))
    calls.clear()
    assert run() == RangeSyncResult(3, 0, 0, 0)
    assert not calls and _state(pg_handle) == before
    with pytest.raises(ManagedDestinationError):
        sync_sqlserver_users(lambda: source, pg_handle.connect)
    rows[:] = AFTER_CHANGE
    with monkeypatch.context() as patch:
        _fail_after_save(patch)
        with pytest.raises(OSError, match="checkpoint"):
            run("replacement")
    assert _state(pg_handle) == before
    assert run() == RangeSyncResult(1, 2, 0, 4)
    assert _state(pg_handle)[:2] == (rows, _expected(rows))
    assert run("replacement") == RangeSyncResult(0, 3, 0, 5)
    rows.clear()
    assert run("replacement") == RangeSyncResult(0, 0, 3, 0)
    assert _state(pg_handle)[:2] == (list(AFTER_CHANGE), [])


@pytest.mark.mssql
def test_sqlserver_range_steps(mssql_handle, pg_handle, monkeypatch):
    db = mssql_handle.mutation
    seed(db)

    def run():
        return _run(mssql_handle.connect_replication, pg_handle)

    with pytest.raises(RuntimeError, match="ALLOW_SNAPSHOT_ISOLATION"):
        run()
    assert mssql_handle.database == "tollipon"
    with mssql_handle.admin.cursor() as cur:
        cur.execute("ALTER DATABASE [tollipon] SET ALLOW_SNAPSHOT_ISOLATION ON")

    def check(target):
        actual, summaries, _ = _state(pg_handle)
        assert actual == sorted(target)
        assert summaries == _expected(source_rows(db))
        for key, elen, email, nlen, name in source_text_bytes(db):
            _, e, n, _ = next(row for row in actual if row[0] == key)
            assert (elen, email) == (len(utf16le(e)), utf16le(e))
            assert (nlen, name) == (
                (None, None) if n is None else (len(utf16le(n)), utf16le(n))
            )

    assert run() == RangeSyncResult(0, 3, 0, 4)
    check(SEED)
    before = _state(pg_handle)
    assert run() == RangeSyncResult(3, 0, 0, 0)
    assert _state(pg_handle) == before
    mutate(db)
    with monkeypatch.context() as patch:
        _fail_after_save(patch)
        with pytest.raises(OSError, match="checkpoint"):
            run()
    assert _state(pg_handle) == before
    assert run() == RangeSyncResult(1, 2, 0, 4)
    check(AFTER_CHANGE)
    assert run() == RangeSyncResult(3, 0, 0, 0)
    delete_user(db, 42)
    assert run() == RangeSyncResult(2, 1, 0, 2)
    check(AFTER_CHANGE)
    delete_user(db, -7)
    assert run() == RangeSyncResult(2, 0, 1, 0)
    check(AFTER_CHANGE)
    with db.cursor() as cur:
        cur.execute("INSERT INTO dbo.[user] VALUES(-7,N'lin@example.test',N'',1)")
    assert run() == RangeSyncResult(2, 1, 0, 1)
    check(AFTER_CHANGE)

    def edit(name):
        with db.cursor() as cur:
            cur.execute("UPDATE dbo.[user] SET display_name=%s WHERE id=0", (name,))

    for value in (None, "A", "B", "B ", "Z" * 5000):
        edit(value)
        assert run() == RangeSyncResult(2, 1, 0, 2)
        check([*source_rows(db), SEED[0]])

    with db.cursor() as cur:
        cur.execute("""INSERT INTO dbo.[user] VALUES
            (-9223372036854775808,N'min',NULL,1),(9223372036854775807,N'max',N'',0)""")
        cur.execute(""";WITH seq AS (SELECT 1 AS value UNION ALL SELECT value+1 FROM seq WHERE value<150) INSERT INTO dbo.[user] SELECT value+10000,N'x',NULL,1
            FROM seq OPTION (MAXRECURSION 150)""")
    old = source_rows(db)
    original = ranges._summaries

    def racing(source):
        result = original(source)
        edit("next")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(ranges, "_summaries", racing)
        # Force a payload read in bucket zero while the writer commits.
        _run(mssql_handle.connect_replication, pg_handle, "second")
    assert _state(pg_handle)[:2] == (sorted([*old, SEED[0]]), _expected(old))
    assert _run(
        mssql_handle.connect_replication, pg_handle, "second"
    ) == RangeSyncResult(5, 1, 0, 2)
    check([*source_rows(db), SEED[0]])
