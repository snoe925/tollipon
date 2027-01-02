"""Opt-in update workload for AccountHistory. Insert-only events ignore updates."""

import argparse
import json
import platform
from dataclasses import replace
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

import duckdb
import psycopg
from examples.account_history import account_policy

from tests.integration.conftest import postgres_container
from tests.integration.crossover import _copy
from tests.integration.freshness import MIN, NOW, _measure
from tests.integration.history_cases import (
    BIG,
    DAY,
    SEED,
    TODAY,
    expected,
    seed_history,
)
from tollipon.policies import ByDate, Tier

RECENT = TODAY - 7 * DAY
PHASES = (
    ("cluster", '"ReferenceDate"=%s', (TODAY,), lambda d, a: d == TODAY),
    ("recent", '"ReferenceDate">=%s', (RECENT,), lambda d, a: d >= RECENT),
    ("scattered", '"AccountId"=%s', (BIG,), lambda d, a: a == BIG),
    ("even_ids", 'mod("AccountId",2)=0', (), lambda d, a: a % 2 == 0),
    ("all_rows", "true", (), lambda d, a: True),
)
NORMAL = account_policy("AccountHistory")
ALL_DATES = replace(
    NORMAL, refresh=ByDate("ReferenceDate", (Tier(729, 15 * MIN), Tier(None, None)))
)


def compare(pg, folder, scale, repeat):
    data = expected(scale)
    seed_history(pg, data)
    paths = {
        "recent": folder / "recent.duckdb",
        "all_dates": folder / "all_dates.duckdb",
    }
    policies = {"recent": NORMAL, "all_dates": ALL_DATES}
    for name, path in paths.items():
        _measure(pg, path, None, NOW, data, seed_batch_days=32, policy=policies[name])
    stale = set()
    results = {}
    for index, (label, where, params, includes) in enumerate(PHASES, 1):
        changes = {k for k in data if includes(*k)}
        with pg.transaction():
            updated = pg.execute(
                'UPDATE public."AccountHistory" SET "BalanceCents"="BalanceCents"+1 WHERE '
                + where,
                params,
            )
            assert updated.rowcount == len(changes)
        for key in changes:
            data[key] += 1
        stale.update(k for k in changes if k[0] < RECENT)
        at = NOW + index * 15 * MIN
        methods = ["bulk", "all_dates", "recent"]
        offset = (repeat + index) % len(methods)
        sample = {"changed": len(changes)}
        for method in methods[offset:] + methods[:offset]:
            if method == "bulk":
                stats = _copy(pg, folder / "bulk.duckdb", data)
                sample[method] = {
                    "elapsed_ms": stats["elapsed_ms"],
                    "logical_blocks": stats["logical_blocks"],
                    "writes": stats["writes"],
                    "stale": 0,
                }
                continue
            stats = _measure(pg, paths[method], None, at, data, policy=policies[method])
            affected = {d for d, _ in changes if method == "all_dates" or d >= RECENT}
            assert stats["writes"] == sum(d in affected for d, _ in data)
            assert stats["stale"] == (len(stale) if method == "recent" else 0)
            assert stats["missing"] == 0
            sample[method] = {
                k: stats[k] for k in ("elapsed_ms", "logical_blocks", "writes", "stale")
            }
        results[label] = sample
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.scale, args.repeats) < 1:
        parser.error("scale and repeats must be positive")
    reports = []
    for i in range(args.repeats):
        with TemporaryDirectory() as tmp, postgres_container() as handle:
            pg = handle.connection
            report = compare(pg, Path(tmp), args.scale, i)
            reports.append(report)
            print(
                json.dumps(
                    {
                        "repeat": i + 1,
                        "seed": SEED,
                        "scale": args.scale,
                        "python": platform.python_version(),
                        "duckdb": duckdb.__version__,
                        "psycopg": psycopg.__version__,
                        "pg": pg.info.server_version,
                        "phases": report,
                    }
                ),
                flush=True,
            )
    for label in reports[0]:
        summary = {
            method: {
                key: median(run[label][method][key] for run in reports)
                for key in reports[0][label][method]
            }
            for method in ("bulk", "all_dates", "recent")
        }
        print(
            json.dumps(
                {
                    "phase": label,
                    "changed": reports[0][label]["changed"],
                    "medians": summary,
                }
            ),
            flush=True,
        )


if __name__ == "__main__":
    main()
