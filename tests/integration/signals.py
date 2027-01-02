"""Compare timestamp-only and combined discovery on the same quiescent source."""

import argparse
import json
import platform
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

import duckdb
import psycopg
from examples.combined import change_policy

from tests.integration.change_cases import (
    BIG,
    DAY,
    INSERT,
    NOW,
    OLD,
    TODAY,
    inspect,
    seed,
)
from tests.integration.conftest import postgres_container
from tests.integration.freshness import _explain
from tests.integration.history_cases import SEED, expected
from tollipon import changes, sync_table


def _indexes(node):
    if "Index Name" in node:
        yield node["Index Name"]
    for child in node.get("Plans", []):
        yield from _indexes(child)


def _run(pg, path, at, combined, data):
    queries = []
    read, pages = changes._read, changes._pages

    def record(cur, sql, params):
        queries.append((sql, params))
        return read(cur, sql, params)

    def stream(cur, sql, params):
        queries.append((sql, params))
        yield from pages(cur, sql, params)

    policy = change_policy(combined=combined)
    with (
        patch.object(changes, "_read", record),
        patch.object(changes, "_pages", stream),
    ):
        start = perf_counter()
        result = sync_table(
            pg, path, policy=policy, job_id="fixture", source_id="ledger", as_of=at
        )
        elapsed = perf_counter() - start
    rows, progress, checks = inspect(path)
    actual = {row[:2]: row[2:] for row in rows}
    assert progress[0] == at and len(checks) == (8 if combined else 0)
    assert not (actual.keys() - data.keys())
    evidence = _explain(pg, queries)
    plans = evidence["plans"]
    return {
        "elapsed_ms": round(elapsed * 1000, 2),
        "logical_blocks": evidence["logical_blocks"],
        "indexes": sorted({idx for p in plans for idx in _indexes(p["Plan"])}),
        "payload": result.payload_rows,
        "writes": result.rows_written,
        "summaries": result.summary_rows,
        "missing": len(data.keys() - actual.keys()),
        "stale": sum(v != data[k] for k, v in actual.items()),
        "plans": plans,
    }


def compare(pg, folder, scale, repeat):
    data = {
        key: (cents, i, NOW - DAY)
        for i, (key, cents) in enumerate(expected(scale).items(), 1)
    }
    seed(pg, ((*k, *v) for k, v in data.items()))
    phases = {}
    for index, name in enumerate(("seed", "unchanged", "scattered", "stale_stamps")):
        if name == "scattered":
            # All updated rows have the same exact server-side timestamp.
            at = NOW + 2 * DAY / 24
            pg.execute(
                'UPDATE public."AccountChange" SET "BalanceCents"="BalanceCents"+1,"ModifiedAt"=%s WHERE "AccountId"=%s',
                (at, BIG),
            )
            for key, (c, i, stamp) in data.items():
                if key[1] == BIG:
                    data[key] = (c + 1, i, at)
        if name == "stale_stamps":
            key = (OLD, -999)
            data[key] = (99, len(data) + 1, NOW - DAY)
            pg.execute(INSERT, (*key, *data[key]))
            for day in (OLD, TODAY):
                pg.execute(
                    'UPDATE public."AccountChange" SET "BalanceCents"="BalanceCents"+2 WHERE "ReferenceDate"=%s AND "AccountId"=-7',
                    (day,),
                )
                c, i, stamp = data[day, -7]
                data[day, -7] = (c + 2, i, stamp)
        pg.commit()
        phases[name] = {}
        for combined in (False, True) if (repeat + index) % 2 else (True, False):
            mode = "combined" if combined else "modified"
            stats = _run(
                pg,
                folder / f"{mode}.duckdb",
                NOW + (index + 1) * DAY / 24,
                combined,
                data,
            )
            if name == "stale_stamps":
                assert (stats["missing"], stats["stale"]) == (
                    (0, 1) if combined else (1, 2)
                )
            else:
                assert stats["missing"] == stats["stale"] == 0
            if name == "scattered":
                assert stats["writes"] == 729
            phases[name][mode] = stats
    return phases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--plans", action="store_true")
    args = parser.parse_args()
    if min(args.scale, args.repeats) < 1:
        parser.error("use positive scales and repeats")
    for i in range(args.repeats):
        with TemporaryDirectory() as tmp, postgres_container() as handle:
            pg = handle.connection
            phases = compare(pg, Path(tmp), args.scale, i)
            print(
                json.dumps(
                    {
                        "repeat": i + 1,
                        "seed": SEED,
                        "scale": args.scale,
                        "postgres": pg.info.server_version,
                        "duckdb": duckdb.__version__,
                        "psycopg": psycopg.__version__,
                        "python": platform.python_version(),
                    }
                ),
                flush=True,
            )
            for name, methods in phases.items():
                if not args.plans:
                    for stats in methods.values():
                        del stats["plans"]
                print(json.dumps({"phase": name, **methods}), flush=True)


if __name__ == "__main__":
    main()
