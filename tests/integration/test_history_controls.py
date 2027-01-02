"""Explicit step-by-step references for the later selective refresh tests."""

from datetime import date
from hashlib import sha256
from struct import pack

import duckdb
import pytest

from tests.integration.history_cases import (
    BIG,
    DAY,
    FIRST,
    FULL,
    GAP,
    START,
    TODAY,
    controls,
    expected,
    seed_history,
)

pytestmark = pytest.mark.integration


def read(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return {
            (d, a): c
            for d, a, c in db.execute('SELECT * FROM "AccountHistory"').fetchall()
        }


def test_controls(pg_source, tmp_path):
    pg = pg_source
    data = expected()
    seed_history(pg, data)
    target = tmp_path / "full.duckdb"
    stats, summaries = controls(pg, target)
    assert read(target) == data
    assert stats["full"]["rows_transferred"] == len(data) == 2552
    assert stats["summaries"]["rows_transferred"] == 729
    frames = {}
    for (day, account), cents in sorted(data.items()):
        frames.setdefault(day, bytearray()).extend(
            pack(">iqq", (day - date(2000, 1, 1)).days, account, cents)
        )
    assert summaries == [
        (d, len(b) // 20, sha256(b).digest()) for d, b in frames.items()
    ]
    assert GAP not in frames
    assert all((START + n * DAY, BIG) in data for n in (-1, 0, 1))

    limited = {k: v for k, v in data.items() if k[0] >= START}
    extra = (TODAY, -999)
    with duckdb.connect(str(target)) as db:
        db.execute('INSERT INTO "AccountHistory" VALUES (?, ?, ?)', [*extra, 777])
    replica = data | {extra: 777}
    stale = set()
    missing = set()
    retained = {extra}
    for key, value in [
        ((TODAY, BIG), -1),
        ((TODAY - 14 * DAY, -7), 12),
        ((START, BIG), 38),
        ((GAP, BIG), 91),
        ((FIRST - DAY, BIG), 19),
        ((TODAY, -7), None),
    ]:
        if value is None:
            pg.execute(
                'DELETE FROM public."AccountHistory" WHERE "ReferenceDate"=%s AND "AccountId"=%s',
                key,
            )
            del data[key]
            del limited[key]
            retained.add(key)
        else:
            pg.execute(
                'INSERT INTO public."AccountHistory" VALUES (%s,%s,%s) ON CONFLICT ("ReferenceDate","AccountId") DO UPDATE SET "BalanceCents"=excluded."BalanceCents"',
                (*key, value),
            )
            data[key] = value
            if key[0] >= START:
                limited[key] = value
            if key in replica:
                stale.add(key)
            else:
                missing.add(key)
        assert pg.execute(FULL).fetchall() == sorted((*k, v) for k, v in data.items())
        assert pg.execute(
            'SELECT * FROM public."AccountHistory" WHERE "ReferenceDate">=%s ORDER BY 1,2',
            (START,),
        ).fetchall() == sorted((*k, v) for k, v in limited.items())
        actual = read(target)
        assert actual == replica
        assert actual.keys() - data.keys() == retained
        assert data.keys() - actual.keys() == missing
        assert {k for k in data.keys() & actual.keys() if actual[k] != data[k]} == stale
    assert not pg.execute(
        'SELECT * FROM public."AccountHistory" WHERE "ReferenceDate">=%s',
        (TODAY + DAY,),
    ).fetchall()


def test_baseline_cannot_mask_return_to_original(pg_source, tmp_path):
    from tests.integration.user_cases import SEED, seed
    from tollipon.users import ManagedDestinationError, sync_user_ranges, sync_users

    seed(pg_source)
    path = tmp_path / "ranges.duckdb"
    args = {"job_id": "replica", "source_id": "fixture"}
    assert sync_user_ranges(pg_source, path, **args).rows_fetched == len(SEED)
    pg_source.execute("""UPDATE public."user" SET display_name='B' WHERE id=42""")
    pg_source.commit()
    with pytest.raises(ManagedDestinationError):
        sync_users(pg_source, path)
    fresh = tmp_path / "fresh.duckdb"
    assert sync_users(pg_source, fresh).inserted == len(SEED)
    pg_source.execute(
        'UPDATE public."user" SET display_name=%s WHERE id=42', (SEED[0][2],)
    )
    pg_source.commit()
    assert sync_user_ranges(pg_source, path, **args).rows_fetched == 0
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute('SELECT * FROM "user" ORDER BY id').fetchall() == sorted(SEED)
