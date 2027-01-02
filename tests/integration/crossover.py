"""Opt-in, paired PostgreSQL to DuckDB timing sweep. No production connections."""

import argparse
import itertools
import json
import platform
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

import duckdb
import psycopg

from tests.integration.conftest import postgres_container
from tests.integration.freshness import MIN, NOW, _control, _measure
from tests.integration.history_cases import FULL, SEED, expected, seed_history

SCALES = (1, 4, 8, 16, 32, 100, 500)


def crossover(samples):
    """Bracket a sustained median win. Avoid extrapolating past measured sizes."""
    if not samples or any(
        a["rows"] >= b["rows"] for a, b in itertools.pairwise(samples)
    ):
        raise ValueError("expected increasing table sizes")
    losses = [i for i, s in enumerate(samples) if s["refresh_ms"] >= s["copy_ms"]]
    if not losses:
        return {"first_faster_at_or_below": samples[0]["rows"]}
    boundary = losses[-1] + 1
    if boundary == len(samples):
        return {"no_sustained_win_through": samples[-1]["rows"]}
    return {
        "last_full_win_or_tie": samples[boundary - 1]["rows"],
        "first_sustained_refresh_win": samples[boundary]["rows"],
    }


def _verify_seed(path):
    with duckdb.connect(str(path), read_only=True) as db:
        return db.execute("SELECT * FROM tollipon.history_dates ORDER BY 1").fetchall()


def _copy(pg, path, data):
    control = _control(pg, FULL, path)
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute("SELECT count(*) FROM replica").fetchone() == (len(data),)
        assert {
            (d, a): v for d, a, v in db.execute("SELECT * FROM replica").fetchall()
        } == data
    path.unlink()
    return control


def measure(pg, folder, scale, repeats):
    data = expected(scale)
    seed_history(pg, data)
    seeds = {}
    for days in (1, 32):
        path = folder / f"seed{days}.duckdb"
        run = _measure(pg, path, None, NOW, data, seed_batch_days=days)
        assert run["writes"] == len(data) and run["summary_rows"] == 730
        assert run["date_commits"] == (730 + days - 1) // days
        seeds[str(days)] = {"ms": run["elapsed_ms"], "commits": run["date_commits"]}
    path = folder / "seed32.duckdb"
    assert _verify_seed(path) == _verify_seed(folder / "seed1.duckdb")
    pairs = []
    for i in range(repeats + 1):
        # Pair zero warms both paths. The fixture stays quiescent.
        at = NOW + 15 * (i + 1) * MIN
        pair = {}
        for method in ("copy", "refresh") if i % 2 else ("refresh", "copy"):
            if method == "copy":
                stats = _copy(pg, folder / "bulk.duckdb", data)
            else:
                stats = _measure(pg, path, None, at, data, seed_batch_days=32)
                assert stats["summary_rows"] == stats["date_commits"] == 8
                assert not any(
                    stats[k] for k in ("writes", "missing", "stale", "payload_rows")
                )
            pair[method] = stats["elapsed_ms"]
            pair[method + "_blocks"] = stats["logical_blocks"]
        if i:
            pairs.append(pair)
    return {
        "scale": scale,
        "rows": len(data),
        "seeds": seeds,
        "pairs": pairs,
        "copy_ms": median(p["copy"] for p in pairs),
        "refresh_ms": median(p["refresh"] for p in pairs),
        "refresh_wins": sum(p["refresh"] < p["copy"] for p in pairs),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scales", type=int, nargs="+", default=SCALES)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if (
        args.repeats < 1
        or min(args.scales) < 1
        or list(args.scales) != sorted(set(args.scales))
    ):
        parser.error("use positive repeats and strictly increasing positive scales")
    samples = []
    for scale in args.scales:
        with TemporaryDirectory() as tmp, postgres_container() as handle:
            pg = handle.connection
            sample = measure(pg, Path(tmp), scale, args.repeats)
            samples.append(sample)
            print(
                json.dumps(
                    {
                        "seed": SEED,
                        "python": platform.python_version(),
                        "pg": pg.info.server_version,
                        "psycopg": psycopg.__version__,
                        "duckdb": duckdb.__version__,
                        "repeats": args.repeats,
                        **sample,
                    }
                ),
                flush=True,
            )
    print(json.dumps({"crossover": crossover(samples)}), flush=True)


if __name__ == "__main__":
    main()
