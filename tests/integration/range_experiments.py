"""Run both user replicas against identical, quiescent PostgreSQL phases."""

import argparse
import json
import random
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from tests.integration.conftest import postgres_container
from tests.integration.user_cases import CREATE_USER_TABLE_SQL
from tollipon import postgres_user_ranges as ranges
from tollipon import users


def _fixture():
    keys = [
        bucket * 10000 + offset
        for bucket in range(-8, 8)
        for offset in range(0, 128 * 73, 73)
    ] + [-(2**63), 2**53 + 1, 2**63 - 1]
    return {
        k: (k, f"{k}@example.test", "界" * 5462 if i % 32 == 0 else f"user {i}", True)
        for i, k in enumerate(keys)
    }


def _traffic(rows, changed, width):
    """Logical field bytes, excluding protocol, compression and null framing."""
    groups = {k // width for k in rows}
    dirty = {k // width for k in changed}
    payload = [row for k, row in rows.items() if k // width in dirty]
    return {
        "summaries": len(groups),
        "summary_bytes": (40 if width == 1 else 56) * len(groups),
        "payload_rows": len(payload),
        "payload_bytes": sum(
            9 + len(email.encode()) + len((name or "").encode())
            for _, email, name, _ in payload
        ),
    }


def _verify(path, rows, incremental):
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute('SELECT * FROM main."user" ORDER BY id').fetchall() == sorted(
            rows.values()
        )
        if not incremental:
            return 0
        # All persisted scalar values including repeated identities and binding.
        size = 0
        for table in ("source_ranges", "target_bindings"):
            for row in db.execute(f"SELECT * FROM tollipon.{table}").fetchall():
                for value in row:
                    if isinstance(value, int):
                        size += 8
                    elif isinstance(value, bytes):
                        size += len(value)
                    else:
                        size += len(value.encode())
        return size


def _blocks(pg, dirty):
    queries = [(users._SELECT_SOURCE_SQL, None)]
    if dirty is not None:
        queries = [(ranges._summary_complete_sql(), None)]
        queries.extend(
            (ranges.RANGE_PAYLOAD_SQL, ranges.clipped_range_bounds(k))
            for k in sorted(dirty)
        )
    total = 0
    with pg.transaction():
        for sql, params in queries:
            root = pg.execute(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, params
            ).fetchone()[0][0]["Plan"]
            total += root["Shared Hit Blocks"] + root["Shared Read Blocks"]
    return total


def _repeat(pg, directory, repeat):
    rows = _fixture()
    with pg.transaction():
        pg.execute(CREATE_USER_TABLE_SQL)
        with pg.cursor().copy('COPY public."user" FROM STDIN') as stream:
            for row in rows.values():
                stream.write_row(row)
        pg.execute('ANALYZE public."user"')

    phases = (
        ("seed", list(rows)),
        ("unchanged", []),
        ("random", random.Random(1729).sample(list(rows), 8)),
        ("clustered", list(rows)[64:72]),
        ("bulk", list(rows)),
    )
    for index, (phase, changed) in enumerate(phases):
        if changed and phase != "seed":
            with pg.transaction():
                result = pg.execute(
                    'UPDATE public."user" SET active=NOT active WHERE id=ANY(%s::bigint[])',
                    (changed,),
                )
                assert result.rowcount == len(changed)
            for k in changed:
                key, email, name, active = rows[k]
                rows[k] = key, email, name, not active

        dirty = {k // 10000 for k in changed}
        fixed = _traffic(rows, changed, 10000)
        full = dict(_traffic(rows, rows, 10000), summaries=0, summary_bytes=0)
        output = {
            "phase": phase,
            "repeat": repeat,
            "changed": len(changed),
            "full": full,
            "fixed": fixed,
            "estimate_1000": _traffic(rows, changed, 1000),
            "estimate_row": _traffic(rows, changed, 1),
        }
        order = ["full", "fixed"]
        if (repeat + index) % 2:
            order.reverse()
        for name in order:
            path = directory / (name + ".duckdb")
            start = perf_counter()
            if name == "full":
                result = users.sync_users(pg, path)
            else:
                result = users.sync_user_ranges(
                    pg, path, job_id="experiment", source_id="fixture"
                )
            output[name]["ms"] = round((perf_counter() - start) * 1000, 2)
            if name == "full":
                assert result.inserted + result.updated == len(changed)
                full["writes"] = result.inserted + result.updated
            else:
                assert result == users.RangeSyncResult(
                    fixed["summaries"] - len(dirty),
                    len(dirty),
                    0,
                    fixed["payload_rows"],
                )
                fixed["writes"] = result.rows_fetched
            output[name]["metadata_bytes"] = _verify(path, rows, name == "fixed")
        full["logical_blocks"] = _blocks(pg, None)
        fixed["logical_blocks"] = _blocks(pg, dirty)
        print(json.dumps(output), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    for repeat in range(1, args.repeats + 1):
        with postgres_container() as handle, TemporaryDirectory() as tmp:
            _repeat(handle.connection, Path(tmp), repeat)


if __name__ == "__main__":
    main()
