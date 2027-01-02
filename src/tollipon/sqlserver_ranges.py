"""SQL Server SNAPSHOT to PostgreSQL, using SQL Server's own saved digests."""

from contextlib import closing, contextmanager

from . import sqlserver_users as baseline
from .postgres_user_ranges import RangeSummary, clipped_range_bounds
from .users import RangeSyncResult, _assert_payload_matches, _require_run_identity

SCOPE = (
    "dbo.user->public.user/id-email-display_name-active/mssql-utf16le-hex-v1/floor10000"
)
# The outer join emits one explicit empty marker even when no bucket exists.
SUMMARY_SQL = """
WITH framed AS (
 SELECT id,
   id / 10000 - CASE WHEN id < 0 AND id % 10000 <> 0 THEN 1 ELSE 0 END AS bucket,
   HASHBYTES('SHA2_256',
     CONVERT(varbinary(max),0x01) + CONVERT(binary(8),id)
     + 0x01 + CONVERT(binary(8),DATALENGTH(email)) + CONVERT(varbinary(max),email)
     + CASE WHEN display_name IS NULL THEN CONVERT(varbinary(max),0x00)
            ELSE CONVERT(varbinary(max),0x01) + CONVERT(binary(8),DATALENGTH(display_name))
                  + CONVERT(varbinary(max),display_name) END
     + CONVERT(binary(1),CONVERT(tinyint,active))) AS digest
 FROM dbo.[user]
), grouped AS (
 SELECT bucket,COUNT_BIG(*) AS n, COUNT_BIG(digest) AS hashed,
        HASHBYTES('SHA2_256',STRING_AGG(CONVERT(varchar(max),digest,2),'')
            WITHIN GROUP (ORDER BY id)) AS range_hash
 FROM framed GROUP BY bucket
)
SELECT g.bucket,g.range_hash,g.n,g.hashed,COUNT_BIG(g.bucket) OVER ()
FROM (VALUES(1)) AS anchor(v) LEFT JOIN grouped AS g ON 1=1
ORDER BY g.bucket
"""
_PAYLOAD = baseline._SELECT_SOURCE_SQL.replace(
    "ORDER BY id", "WHERE id BETWEEN %s AND %s ORDER BY id"
)
_UPSERT = """
INSERT INTO public."user" (id,email,display_name,active) VALUES (%s,%s,%s,%s)
ON CONFLICT(id) DO UPDATE SET email=excluded.email,
    display_name=excluded.display_name, active=excluded.active
"""


@contextmanager
def _snapshot(factory):
    with closing(factory()) as source:
        baseline._prepare_owned_source(source)
        with source.cursor() as cur:
            cur.execute(
                "SELECT DB_NAME(),snapshot_isolation_state FROM sys.databases WHERE database_id=DB_ID()"
            )
            state = cur.fetchone()
            if not state or state[1] != 1:
                raise RuntimeError(
                    "source requires operator-enabled ALLOW_SNAPSHOT_ISOLATION"
                )
            cur.execute("SET TRANSACTION ISOLATION LEVEL SNAPSHOT")
            cur.execute("BEGIN TRANSACTION")
            try:
                cur.execute(baseline._SOURCE_MODE_SQL)
                if tuple(cur.fetchone()) != (1, 5):
                    raise RuntimeError("expected an owned SNAPSHOT transaction")
                baseline._validate_source_schema(source)
                yield source, state[0]
            finally:
                cur.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")


def _summaries(source):
    with source.cursor() as cur:
        cur.execute(SUMMARY_SQL)
        rows = cur.fetchall()
    if not rows:
        raise ValueError("missing SQL Server summary envelope")
    if len(rows) == 1 and tuple(rows[0]) == (None, None, None, None, 0):
        return {}
    summaries = {}
    for key, digest, count, hashed, total in rows:
        lo, hi = clipped_range_bounds(key)
        if (
            total != len(rows)
            or key in summaries
            or type(count) is not int
            or count != hashed
            or not 1 <= count <= hi - lo + 1
            or not isinstance(digest, bytes)
            or len(digest) != 32
        ):
            raise ValueError("incomplete or invalid SQL Server summary")
        summaries[key] = RangeSummary(key, digest, count)
    return summaries


def _fetch(source, summary):
    with source.cursor() as cur:
        cur.execute(_PAYLOAD, clipped_range_bounds(summary.range_id))
        rows = tuple(baseline._as_sqlserver_user_row(row) for row in cur.fetchall())
    _assert_payload_matches(summary.range_id, summary, rows)
    return rows


def _prepare(target, job_id, source_id, database):
    baseline._ensure_target_schema(target)
    target.execute("CREATE SCHEMA IF NOT EXISTS tollipon")
    target.execute("""CREATE TABLE IF NOT EXISTS tollipon.sqlserver_binding (
        singleton boolean PRIMARY KEY CHECK(singleton),
        job_id text NOT NULL, source_id text NOT NULL, source_database text NOT NULL,
        scope_version text NOT NULL, target_oid oid NOT NULL)""")
    target.execute("""CREATE TABLE IF NOT EXISTS tollipon.sqlserver_ranges (
        range_id bigint PRIMARY KEY, source_sha256 bytea NOT NULL CHECK(octet_length(source_sha256)=32),
        source_count bigint NOT NULL CHECK(source_count BETWEEN 1 AND 10000))""")
    oid = target.execute("""SELECT 'public."user"'::regclass::oid""").fetchone()[0]
    scope = (job_id, source_id, database, SCOPE, oid)
    prior = target.execute("""SELECT job_id,source_id,source_database,scope_version,target_oid
                            FROM tollipon.sqlserver_binding""").fetchall()
    if prior != [scope]:
        target.execute("DELETE FROM tollipon.sqlserver_ranges")
        target.execute("DELETE FROM tollipon.sqlserver_binding")
        target.execute(
            "INSERT INTO tollipon.sqlserver_binding VALUES (true,%s,%s,%s,%s,%s)", scope
        )
        return {}
    return {
        k: RangeSummary(k, h, n)
        for k, h, n in target.execute(
            "SELECT range_id,source_sha256,source_count FROM tollipon.sqlserver_ranges"
        ).fetchall()
    }


def _save(target, summary, rows):
    with target.cursor() as cur:
        cur.executemany(_UPSERT, rows)
        cur.execute(
            """INSERT INTO tollipon.sqlserver_ranges VALUES (%s,%s,%s)
            ON CONFLICT (range_id) DO UPDATE SET source_sha256=excluded.source_sha256,
            source_count=excluded.source_count""",
            (summary.range_id, summary.source_sha256, summary.source_count),
        )


def sync_sqlserver_user_ranges(
    source_factory: baseline.SourceFactory,
    target_factory: baseline.TargetFactory,
    *,
    job_id: str,
    source_id: str,
) -> RangeSyncResult:
    """Own both connections. Commit the complete run and its binding atomically."""
    job_id = _require_run_identity(job_id, "job_id")
    source_id = _require_run_identity(source_id, "source_id")
    with closing(target_factory()) as target:
        baseline._require_idle_target(target)
        with target.transaction():
            baseline._acquire_target_lock(target)
            with _snapshot(source_factory) as (source, database):
                saved = _prepare(target, job_id, source_id, database)
                current = _summaries(source)
                applied = skipped = fetched = 0
                for key, summary in current.items():
                    if saved.get(key) == summary:
                        skipped += 1
                        continue
                    rows = _fetch(source, summary)
                    _save(target, summary, rows)
                    applied += 1
                    fetched += len(rows)
                empty = saved.keys() - current.keys()
                for key in empty:
                    target.execute(
                        "DELETE FROM tollipon.sqlserver_ranges WHERE range_id=%s",
                        (key,),
                    )
    return RangeSyncResult(skipped, applied, len(empty), fetched)
