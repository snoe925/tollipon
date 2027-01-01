"""SQL Server fixture value, login and compatibility checks."""

from __future__ import annotations

import pytest

from tests.integration.mssql_fixture import DATABASE_NAME, MssqlHandle

pytestmark = [pytest.mark.integration, pytest.mark.mssql]

# Independent literals. Do not derive these from production conversion code.
UNICODE_CASES: tuple[tuple[int, str | None, bool], ...] = (
    (1, "Ada O'Neil", True),
    (-7, None, False),
    (0, "", True),
    (2, "Zoë", False),
    (3, "李梅", True),
    (4, "emoji 😀", True),
    (5, "e\u0301", True),
    (6, "  ", False),
    (9007199254740993, "bigint-safe", True),
    (9223372036854775807, "max-bigint", True),
    (-9223372036854775808, "min-bigint", False),
)


def _logical_bit(value: object) -> bool:
    if value is True or value == 1:
        return True
    if value is False or value == 0:
        return False
    raise AssertionError(f"unsupported BIT driver value: {value!r}")


def test_mutation_login_writes_and_replication_login_cannot(
    mssql_handle: MssqlHandle,
) -> None:
    mutation = mssql_handle.mutation
    replication = mssql_handle.replication
    with mutation.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE dbo.fixture_value (
                id BIGINT NOT NULL PRIMARY KEY,
                label NVARCHAR(MAX) NULL,
                active BIT NOT NULL
            )
            """
        )
        for row in UNICODE_CASES:
            cur.execute(
                "INSERT INTO dbo.fixture_value (id, label, active) "
                "VALUES (%s, %s, %s)",
                row,
            )

    with replication.cursor() as cur:
        cur.execute(
            "SELECT id, label, active FROM dbo.fixture_value ORDER BY id"
        )
        fetched = cur.fetchall()

    expected = tuple(sorted(UNICODE_CASES, key=lambda item: item[0]))
    actual = []
    for row in fetched:
        assert isinstance(row[0], int)
        if row[1] is not None:
            assert isinstance(row[1], str)
        actual.append((row[0], row[1], _logical_bit(row[2])))
    assert tuple(actual) == expected

    with mutation.cursor() as cur:
        cur.execute(
            """
            SELECT id, DATALENGTH(label), CONVERT(varbinary(max), label)
            FROM dbo.fixture_value
            ORDER BY id
            """
        )
        independent = cur.fetchall()
    by_id = {row[0]: row for row in independent}
    assert by_id[-7][1] is None and by_id[-7][2] is None
    assert by_id[0][1] == 0
    emoji = "emoji 😀"
    assert by_id[4][1] == len(emoji.encode("utf-16-le"))
    assert by_id[4][2] == emoji.encode("utf-16-le")
    nfd = "e\u0301"
    assert by_id[5][2] == nfd.encode("utf-16-le")
    assert by_id[5][2] != "é".encode("utf-16-le")

    pymssql = pytest.importorskip("pymssql")
    with replication.cursor() as cur:
        with pytest.raises(pymssql.Error):
            cur.execute(
                "INSERT INTO dbo.fixture_value (id, label, active) "
                "VALUES (%s, %s, %s)",
                (99, "reader-write", True),
            )
        with pytest.raises(pymssql.Error):
            cur.execute(
                "UPDATE dbo.fixture_value SET label = %s WHERE id = %s",
                ("changed", 1),
            )
        with pytest.raises(pymssql.Error):
            cur.execute("DELETE FROM dbo.fixture_value WHERE id = %s", (1,))

    with mutation.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dbo.fixture_value")
        count_row = cur.fetchone()
    assert count_row == (len(UNICODE_CASES),)


def test_compatibility_level_150_on_2022(mssql_handle: MssqlHandle) -> None:
    admin = mssql_handle.admin
    with admin.cursor() as cur:
        cur.execute(
            f"ALTER DATABASE [{DATABASE_NAME}] SET COMPATIBILITY_LEVEL = 150"
        )
        cur.execute(
            "SELECT compatibility_level FROM sys.databases WHERE name = %s",
            (DATABASE_NAME,),
        )
        row = cur.fetchone()
    assert row == (150,)
    with admin.cursor() as cur:
        cur.execute(
            f"ALTER DATABASE [{DATABASE_NAME}] SET COMPATIBILITY_LEVEL = 160"
        )
        cur.execute("SELECT 1")
        ready = cur.fetchone()
    assert ready == (1,)
