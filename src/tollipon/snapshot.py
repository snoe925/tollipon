"""Read-only PostgreSQL snapshots shared by the fixed policy mappings."""

from contextlib import contextmanager

from psycopg import sql
from psycopg.rows import tuple_row

from .users import UnsupportedSchemaError

_SCHEMA = """
SELECT a.attnum, a.attname, a.atttypid::regtype::text, a.attnotnull,
       p.conkey
FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
JOIN pg_constraint p ON p.conrelid=c.oid AND p.contype='p'
WHERE c.oid=%s::regclass AND c.relkind='r'
  AND NOT c.relrowsecurity AND NOT c.relhassubclass
  AND NOT p.condeferrable AND a.attnum>0 AND NOT a.attisdropped
ORDER BY a.attnum
"""
_COLUMNS = {
    "AccountChange": [
        (1, "ReferenceDate", "date", True, [1, 2]),
        (2, "AccountId", "bigint", True, [1, 2]),
        (3, "BalanceCents", "bigint", True, [1, 2]),
        (4, "EventId", "bigint", True, [1, 2]),
        (5, "ModifiedAt", "timestamp with time zone", True, [1, 2]),
    ],
    "AccountHistory": [
        (1, "ReferenceDate", "date", True, [1, 2]),
        (2, "AccountId", "bigint", True, [1, 2]),
        (3, "BalanceCents", "bigint", True, [1, 2]),
    ],
    "LedgerEvent": [
        (1, "EventId", "bigint", True, [1]),
        (2, "AmountCents", "bigint", True, [1]),
    ],
}


@contextmanager
def table_snapshot(source, table):
    columns = _COLUMNS[table]
    name = sql.Identifier("public", table)
    with source.transaction(), source.cursor(row_factory=tuple_row) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("SET LOCAL search_path = pg_catalog")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        cur.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS SHARE MODE").format(name))
        database, clock = cur.execute(
            "SELECT current_database(), transaction_timestamp()"
        ).fetchone()
        if cur.execute(_SCHEMA, (name.as_string(cur),)).fetchall() != columns:
            raise UnsupportedSchemaError(f"incompatible PostgreSQL {table} mapping")
        yield cur, database, clock
