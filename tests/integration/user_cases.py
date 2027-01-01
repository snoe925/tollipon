"""Independent expected rows and source mutations for the user replica tests.

These helpers stay independent of production conversion code and of database
drivers. Callers pass a DB-API style connection.
"""

from __future__ import annotations

from typing import Protocol

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

# Seed order from docs/user-sync.md. Comparisons later sort by numeric id.
SEED: tuple[UserRow, ...] = (
    (42, "ada@example.test", "Ada O'Neil", True),
    (-7, "lin@example.test", None, False),
    (9007199254740993, "mei@example.test", "李梅", True),
    (0, "sam@example.test", "", True),
)

NEW_USER: UserRow = (9, "zoe@example.test", "Zoë", False)

# Source rows after the step 3 UPDATE/INSERT, ordered by numeric id.
AFTER_CHANGE: tuple[UserRow, ...] = (
    (-7, "lin@example.test", "", True),
    (0, "sam@example.test", "", True),
    NEW_USER,
    (42, "ada@example.test", "Ada O'Neil", True),
    (9007199254740993, "mei@example.test", "李梅", True),
)

# PostgreSQL source qualification from the test specification.
_TABLE = 'public."user"'
_COLUMNS = "id, email, display_name, active"

# Same logical DDL as docs/user-sync.md, qualified for the PostgreSQL source.
CREATE_USER_TABLE_SQL = f"""
CREATE TABLE {_TABLE} (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()

# pyformat placeholders match psycopg, the first source driver.
_INSERT_SQL = f"INSERT INTO {_TABLE} ({_COLUMNS}) VALUES (%s, %s, %s, %s)"
_UPDATE_SQL = (
    f"UPDATE {_TABLE} SET display_name = %s, active = %s WHERE id = %s"
)


class DBAPICursor(Protocol):
    def execute(
        self, sql: str, parameters: tuple[object, ...] | None = None
    ) -> object: ...

    def close(self) -> None: ...


class DBAPIConnection(Protocol):
    def cursor(self) -> DBAPICursor: ...

    def commit(self) -> None: ...


def _execute(
    conn: DBAPIConnection,
    sql: str,
    parameters: tuple[object, ...] | None = None,
) -> None:
    cursor = conn.cursor()
    try:
        if parameters is None:
            cursor.execute(sql)
        else:
            cursor.execute(sql, parameters)
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()


def seed(conn: DBAPIConnection) -> None:
    """Create the source table, insert SEED rows, and commit."""
    _execute(conn, CREATE_USER_TABLE_SQL)
    for row in SEED:
        _execute(conn, _INSERT_SQL, row)
    conn.commit()


def mutate(conn: DBAPIConnection) -> None:
    """Apply the step 3 UPDATE and INSERT, then commit."""
    _execute(conn, _UPDATE_SQL, ("", True, -7))
    _execute(conn, _INSERT_SQL, NEW_USER)
    conn.commit()
