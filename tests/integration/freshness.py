"""Run controlled, disposable comparisons. The source is quiescent during each phase."""

import argparse
import json
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

import duckdb
import psycopg
from examples.account_history import account_policy

from tests.integration.history_cases import (
    BIG,
    DAY,
    FIRST,
    FULL,
    SEED,
    START,
    SUMMARY,
    TODAY,
    expected,
    seed_history,
)
from tollipon import refresh, sync_table

NOW = datetime(2027, 1, 14, 10, tzinfo=UTC)
OLD = TODAY - 120 * DAY
MIN = timedelta(minutes=1)
PHASES = [
    ("seed", NOW, {}),
    ("unchanged", NOW + 15 * MIN, {}),
    ("clustered", NOW + 30 * MIN, {(TODAY, BIG): 1, (TODAY, -7): 2}),
    (
        "scattered",
        NOW + 45 * MIN,
        {(TODAY - DAY, BIG): 3, (TODAY - 12 * DAY, BIG): 4, (OLD, BIG): 5},
    ),
    ("backdated", NOW + 60 * MIN, {(START, -999): 6}),
    ("excluded", NOW + 75 * MIN, {(FIRST - DAY, BIG): 7}),
    ("large_gap", NOW + 14 * DAY, {}),
]


def _scans(plan):
    if plan.get("Relation Name") == "AccountHistory":
        yield plan["Node Type"]
    for child in plan.get("Plans", []):
        yield from _scans(child)


def _explain(pg, queries):
    plans = []
    with pg.transaction():
        for sql, params in queries:
            plan = pg.execute(
                "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + sql, params
            ).fetchone()[0][0]
            plans.append(plan)
    return {
        "logical_blocks": sum(
            p["Plan"]["Shared Hit Blocks"] + p["Plan"]["Shared Read Blocks"]
            for p in plans
        ),
        "plans": plans,
        "scans": sorted({scan for p in plans for scan in _scans(p["Plan"])}),
    }


def _control(pg, sql, path):
    start = perf_counter()
    with pg.transaction():
        rows = pg.execute(sql).fetchall()
    full = sql == FULL
    if full:
        with duckdb.connect(str(path)) as db:
            db.execute(
                "CREATE TABLE replica AS SELECT unnest(?::DATE[]) AS d, unnest(?::BIGINT[]) AS a, unnest(?::BIGINT[]) AS c",
                list(zip(*rows)),
            )
    return {
        "elapsed_ms": round(1000 * (perf_counter() - start), 2),
        "payload_rows": len(rows) if full else 0,
        "payload_bytes_est": len(rows) * 20 if full else 0,
        "summary_rows": 0 if full else len(rows),
        "summary_bytes_est": 0 if full else len(rows) * 44,
        "writes": len(rows) if full else 0,
        **_explain(pg, [(sql, ())]),
    }


def _measure(
    pg, path, cutoff, at, data, replay=None, *, seed_batch_days=1, policy=None
):
    queries = []
    read = refresh._read

    def record(cur, sql, params):
        queries.append((sql, params))
        return read(cur, sql, params)

    if policy is None:
        policy = account_policy("AccountHistory", history_start=cutoff)
    with patch.object(refresh, "_read", record):
        start = perf_counter()
        result = sync_table(
            pg,
            path,
            job_id="history",
            source_id="fixture",
            policy=policy,
            as_of=at,
            replay=replay,
            seed_batch_days=seed_batch_days,
        )
        elapsed = perf_counter() - start
    with duckdb.connect(str(path), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        actual = {
            (d, a): c
            for d, a, c in db.execute('SELECT * FROM "AccountHistory"').fetchall()
        }
        checks = db.execute(
            "SELECT checked_at,next_deadline FROM tollipon.history_dates"
        ).fetchall()
    eligible = {k: v for k, v in data.items() if cutoff is None or k[0] >= cutoff}
    mismatches = {
        k for k in eligible.keys() & actual.keys() if eligible[k] != actual[k]
    }
    missing = eligible.keys() - actual.keys()
    touched = {x.day for x in result.plan.selected}
    assert not (actual.keys() - eligible.keys())
    assert not any(k[0] in touched for k in missing | mismatches)
    return {
        "elapsed_ms": round(1000 * elapsed, 2),
        "summary_rows": result.summary_rows,
        "summary_bytes_est": 44 * result.summary_rows,
        "payload_rows": result.payload_rows,
        "payload_bytes_est": 20 * result.payload_rows,
        "writes": result.rows_written,
        "date_commits": result.date_commits,
        "excluded_rows": len(data) - len(eligible),
        "missing": len(missing),
        "stale": len(mismatches),
        "old_correction_stale": (OLD, BIG) in mismatches,
        "max_age_seconds": max((at - t).total_seconds() for t, _ in checks),
        "late_before": sum(x.reason == "overdue" for x in result.plan.selected),
        "late_after": sum(due is not None and due < at for _, due in checks),
        "deferred": len(result.plan.deferred),
        **_explain(pg, queries),
    }


def compare(pg, folder, scale=1):
    data = expected(scale)
    seed_history(pg, data)
    results = {}
    for name, at, edits in PHASES:
        with pg.transaction():
            for (day, account), value in edits.items():
                pg.execute(
                    'INSERT INTO public."AccountHistory" VALUES (%s,%s,%s) ON CONFLICT ("ReferenceDate","AccountId") DO UPDATE SET "BalanceCents"=excluded."BalanceCents"',
                    (day, account, value),
                )
        data.update(edits)
        results[name] = {
            "full": _control(pg, FULL, folder / f"{name}.duckdb"),
            "summaries": _control(pg, SUMMARY, None),
            "selected": _measure(pg, folder / "all.duckdb", None, at, data),
            "limited": _measure(pg, folder / "limited.duckdb", START, at, data),
        }
    results["historical_replay"] = {
        "selected": _measure(pg, folder / "all.duckdb", None, at, data, replay=OLD)
    }
    return {
        "versions": {
            "postgres": pg.info.server_version,
            "duckdb": duckdb.__version__,
            "psycopg": psycopg.__version__,
            "python": platform.python_version(),
        },
        "seed": SEED,
        "scale": scale,
        "cpu": "unavailable",
        "phases": results,
    }


if __name__ == "__main__":
    from tests.integration.conftest import postgres_container

    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.scale, args.repeats) < 1:
        parser.error("scale and repeats must be positive")
    for index in range(args.repeats):
        with TemporaryDirectory() as tmp, postgres_container() as handle:
            report = compare(handle.connection, Path(tmp), args.scale)
            print(
                json.dumps({"repeat": index + 1, "repeats": args.repeats, **report}),
                flush=True,
            )
