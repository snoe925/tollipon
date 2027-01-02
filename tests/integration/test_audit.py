"""Audit data independently of saved progress, then explicitly repair two buckets."""

import duckdb
import pytest
from psycopg.pq import TransactionStatus

from tests.integration.user_cases import SEED, seed
from tollipon.audit import AuditResult, audit_users, invalidate_user_keys
from tollipon.users import sync_user_ranges

pytestmark = pytest.mark.integration


def state(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return [
            db.execute(f"SELECT * FROM {name} ORDER BY ALL").fetchall()
            for name in (
                'main."user"',
                "tollipon.target_bindings",
                "tollipon.source_ranges",
            )
        ]


def test_audit_repair(pg_source, tmp_path):
    path = tmp_path / "edge.duckdb"
    seed(pg_source)
    args = {"job_id": "edge", "source_id": "fixture"}
    with pytest.raises(FileNotFoundError):
        audit_users(pg_source, path)
    assert not path.exists()
    sync_user_ranges(pg_source, path, **args)
    assert audit_users(pg_source, path) == AuditResult((), (), ())
    with duckdb.connect(str(path)) as db:
        db.execute("""UPDATE "user" SET display_name=' ' WHERE id=0""")
        db.execute('DELETE FROM "user" WHERE id=-7')
        db.execute("""INSERT INTO "user" VALUES (17,'local',NULL,false)""")
    assert sync_user_ranges(pg_source, path, **args).ranges_skipped == 3
    before = state(path)
    original = path.read_bytes()
    settings = (pg_source.autocommit, pg_source.read_only, pg_source.isolation_level)
    report = audit_users(pg_source, path)
    assert report == AuditResult((-7,), (0,), (17,))
    assert pg_source.info.transaction_status == TransactionStatus.IDLE
    assert settings == (
        pg_source.autocommit,
        pg_source.read_only,
        pg_source.isolation_level,
    )
    assert path.read_bytes() == original and state(path) == before
    assert pg_source.execute(
        'SELECT * FROM public."user" ORDER BY id'
    ).fetchall() == sorted(SEED)
    pg_source.rollback()
    with pytest.raises(ValueError, match="active"):
        invalidate_user_keys(path, job_id="other", keys=report.missing)
    assert state(path) == before
    assert invalidate_user_keys(
        path, job_id="edge", keys=report.missing + report.mismatched
    ) == (-1, 0)
    assert state(path)[0] == before[0] and len(state(path)[2]) == 1
    repaired = sync_user_ranges(pg_source, path, **args)
    assert repaired.ranges_applied == 2 and repaired.ranges_skipped == 1
    assert state(path)[0] == sorted([*SEED, (17, "local", None, False)])
    assert audit_users(pg_source, path) == AuditResult((), (), (17,))
