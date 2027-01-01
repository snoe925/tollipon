"""Independent SQL Server user-table fixtures for T004.

Expected rows are literals. Helpers stay independent of production conversion
code. Callers pass a DB-API style SQL Server connection.
"""

from __future__ import annotations

from typing import Protocol

# (id, email, display_name, active)
UserRow = tuple[int, str, str | None, bool]

SEED: tuple[UserRow, ...] = (
    (42, "ada@example.test", "Ada O'Neil", True),
    (-7, "lin@example.test", None, False),
    (9007199254740993, "mei@example.test", "李梅", True),
    (0, "sam@example.test", "", True),
)

NEW_USER: UserRow = (9, "zoe@example.test", "Zoë", False)

AFTER_CHANGE: tuple[UserRow, ...] = (
    (-7, "lin@example.test", "", True),
    (0, "sam@example.test", "", True),
    NEW_USER,
    (42, "ada@example.test", "Ada O'Neil", True),
    (9007199254740993, "mei@example.test", "李梅", True),
)

CREATE_USER_TABLE_SQL = """
CREATE TABLE dbo.[user] (
    id BIGINT NOT NULL PRIMARY KEY,
    email NVARCHAR(MAX) NOT NULL,
    display_name NVARCHAR(MAX) NULL,
    active BIT NOT NULL
)
""".strip()

_INSERT_SQL = (
    "INSERT INTO dbo.[user] (id, email, display_name, active) "
    "VALUES (%s, %s, %s, %s)"
)
_UPDATE_SQL = (
    "UPDATE dbo.[user] SET display_name = %s, active = %s WHERE id = %s"
)
_SELECT_SQL = (
    "SELECT id, email, display_name, active FROM dbo.[user] ORDER BY id"
)
_BYTES_SQL = """
SELECT id,
       DATALENGTH(email),
       CONVERT(varbinary(max), email),
       DATALENGTH(display_name),
       CONVERT(varbinary(max), display_name)
FROM dbo.[user]
ORDER BY id
""".strip()


class DBAPICursor(Protocol):
    def execute(
        self, sql: str, parameters: tuple[object, ...] | None = None
    ) -> object: ...

    def fetchall(self) -> list[tuple[object, ...]]: ...

    def close(self) -> None: ...


class DBAPIConnection(Protocol):
    def cursor(self) -> DBAPICursor: ...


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
    """Create dbo.[user], insert SEED rows. Fixture connections autocommit."""
    _execute(conn, CREATE_USER_TABLE_SQL)
    for row in SEED:
        _execute(conn, _INSERT_SQL, row)


def mutate(conn: DBAPIConnection) -> None:
    """Apply the step 3 UPDATE and INSERT."""
    _execute(conn, _UPDATE_SQL, ("", True, -7))
    _execute(conn, _INSERT_SQL, NEW_USER)


def delete_user(conn: DBAPIConnection, user_id: int) -> None:
    _execute(conn, "DELETE FROM dbo.[user] WHERE id = %s", (user_id,))


def drop_user_table(conn: DBAPIConnection) -> None:
    _execute(conn, "DROP TABLE dbo.[user]")


def source_rows(conn: DBAPIConnection) -> tuple[tuple[object, ...], ...]:
    cursor = conn.cursor()
    try:
        cursor.execute(_SELECT_SQL)
        fetched = cursor.fetchall()
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()
    return tuple(tuple(row) for row in fetched)


def source_text_bytes(
    conn: DBAPIConnection,
) -> tuple[tuple[object, ...], ...]:
    cursor = conn.cursor()
    try:
        cursor.execute(_BYTES_SQL)
        fetched = cursor.fetchall()
    finally:
        close = getattr(cursor, "close", None)
        if callable(close):
            close()
    return tuple(tuple(row) for row in fetched)


def utf16le(value: str) -> bytes:
    return value.encode("utf-16-le")
