"""PostgreSQL source-side SHA-256 range summaries against real Docker."""

from __future__ import annotations

import hashlib
import inspect
from pathlib import Path

import psycopg
import pytest
from psycopg.pq import TransactionStatus

import tollipon.postgres_user_ranges as ranges_mod
from tests.integration.postgres_range_encoding import (
    digest_range,
    encode_range,
    encode_row,
    encode_text,
    grouped_rows,
)
from tests.integration.user_cases import SEED, seed
from tollipon.postgres_user_ranges import (
    ENCODING_VERSION,
    RANGE_PAYLOAD_SQL,
    SUMMARY_SQL,
    IdleSourceRequired,
    PostgresUserRangeReader,
    RangeSummary,
    SnapshotRequired,
)

pytestmark = pytest.mark.integration

UserRow = tuple[int, str, str | None, bool]

BIGINT_MIN = -9223372036854775808
BIGINT_MAX = 9223372036854775807
SPARSE_ID = 9007199254740993

_CREATE_SOURCE_SQL = """
CREATE TABLE public."user" (
    id BIGINT PRIMARY KEY,
    email VARCHAR NOT NULL,
    display_name VARCHAR,
    active BOOLEAN NOT NULL
)
""".strip()
_INSERT_SQL = (
    'INSERT INTO public."user" (id, email, display_name, active) '
    "VALUES (%s, %s, %s, %s)"
)
_SELECT_SOURCE_SQL = (
    'SELECT id, email, display_name, active FROM public."user" ORDER BY id'
)

# Literal encodings constructed without the production reader.
# Row (0, "sam@example.test", "", True)
_SAM_ROW_HEX = (
    "01"
    "0000000000000000"
    "01" "00000010" "73616d406578616d706c652e74657374"
    "01" "00000000"
    "01"
)
# Row (-7, "lin@example.test", None, False)
_LIN_ROW_HEX = (
    "01"
    "fffffffffffffff9"
    "01" "00000010" "6c696e406578616d706c652e74657374"
    "00"
    "00"
)
# Empty string versus NULL for display_name on id 0 / email x.
_EMPTY_NAME_HEX = (
    "01" "0000000000000000"
    "01" "00000001" "78"
    "01" "00000000"
    "01"
)
_NULL_NAME_HEX = (
    "01" "0000000000000000"
    "01" "00000001" "78"
    "00"
    "01"
)


def _execute(
    conn: psycopg.Connection,
    sql: str,
    parameters: tuple[object, ...] | None = None,
) -> None:
    with conn.cursor() as cur:
        if parameters is None:
            cur.execute(sql)
        else:
            cur.execute(sql, parameters)


def _create_empty_source(conn: psycopg.Connection) -> None:
    _execute(conn, _CREATE_SOURCE_SQL)
    conn.commit()


def _insert_rows(conn: psycopg.Connection, rows: tuple[UserRow, ...]) -> None:
    for row in rows:
        _execute(conn, _INSERT_SQL, row)
    conn.commit()


def _replace_rows(conn: psycopg.Connection, rows: tuple[UserRow, ...]) -> None:
    _execute(conn, 'DELETE FROM public."user"')
    for row in rows:
        _execute(conn, _INSERT_SQL, row)
    conn.commit()


def _source_rows(conn: psycopg.Connection) -> tuple[UserRow, ...]:
    with conn.cursor() as cur:
        cur.execute(_SELECT_SOURCE_SQL)
        fetched = cur.fetchall()
    conn.rollback()
    return tuple(
        (int(row[0]), str(row[1]), row[2], bool(row[3])) for row in fetched
    )


def _second_connection(source: psycopg.Connection) -> psycopg.Connection:
    info = source.info
    password = info.password
    if not password:
        raise AssertionError("fixture connection did not expose a password")
    return psycopg.connect(
        host=info.host,
        port=info.port,
        user=info.user,
        password=password,
        dbname=info.dbname,
        connect_timeout=2,
    )


def _expected_summaries(
    rows: tuple[UserRow, ...],
) -> tuple[RangeSummary, ...]:
    grouped = grouped_rows(rows)
    summaries = []
    for range_id in sorted(grouped):
        group = grouped[range_id]
        summaries.append(
            RangeSummary(
                range_id=range_id,
                source_sha256=digest_range(group),
                source_count=len(group),
            )
        )
    return tuple(summaries)


def _assert_summary_shape(summaries: tuple[RangeSummary, ...]) -> None:
    for summary in summaries:
        assert type(summary.range_id) is int
        assert type(summary.source_sha256) is bytes
        assert len(summary.source_sha256) == 32
        assert type(summary.source_count) is int
        assert summary.source_count > 0
        assert set(summary.__dataclass_fields__) == {
            "range_id",
            "source_sha256",
            "source_count",
        }


def _snapshot_settings(conn: psycopg.Connection) -> tuple[str, str]:
    with conn.cursor() as cur:
        cur.execute("SHOW transaction_isolation")
        isolation = cur.fetchone()
        cur.execute("SHOW transaction_read_only")
        read_only = cur.fetchone()
    assert isolation is not None and read_only is not None
    return str(isolation[0]), str(read_only[0])


def test_independent_vectors_include_lengths_keys_and_null_markers() -> None:
    assert encode_row((0, "sam@example.test", "", True)).hex() == _SAM_ROW_HEX
    assert encode_row((-7, "lin@example.test", None, False)).hex() == _LIN_ROW_HEX
    assert encode_row((0, "x", "", True)).hex() == _EMPTY_NAME_HEX
    assert encode_row((0, "x", None, True)).hex() == _NULL_NAME_HEX
    assert encode_text(None) == b"\x00"
    assert encode_text("") == b"\x01\x00\x00\x00\x00"
    assert encode_text("ab") == b"\x01\x00\x00\x00\x02ab"
    assert encode_text("李梅") == (
        b"\x01\x00\x00\x00\x06" + "李梅".encode()
    )
    assert encode_text("李梅") != encode_text("李梅 ")
    min_key = encode_row((BIGINT_MIN, "min@example.test", "signed min", False))
    max_key = encode_row((BIGINT_MAX, "max@example.test", "signed max", True))
    assert min_key[1:9] == bytes.fromhex("8000000000000000")
    assert max_key[1:9] == bytes.fromhex("7fffffffffffffff")
    assert encode_row((0, "ab", "c", True)) != encode_row((0, "a", "bc", True))
    assert ENCODING_VERSION == "pg-user-v1"


def test_seed_summaries_match_independent_vectors(
    pg_source: psycopg.Connection,
) -> None:
    seed(pg_source)
    expected_rows = tuple(sorted(SEED, key=lambda row: row[0]))
    with PostgresUserRangeReader(pg_source) as reader:
        isolation, read_only = _snapshot_settings(pg_source)
        assert isolation == "repeatable read"
        assert read_only == "on"
        summaries = reader.summaries()
        payload_by_range = {
            summary.range_id: reader.fetch_range(summary.range_id)
            for summary in summaries
        }
    _assert_summary_shape(summaries)
    assert summaries == _expected_summaries(expected_rows)
    assert [summary.range_id for summary in summaries] == [
        -1,
        0,
        900719925474,
    ]
    assert payload_by_range[-1] == (
        (-7, "lin@example.test", None, False),
    )
    assert payload_by_range[0] == (
        (0, "sam@example.test", "", True),
        (42, "ada@example.test", "Ada O'Neil", True),
    )
    sparse = payload_by_range[900719925474]
    assert sparse == ((SPARSE_ID, "mei@example.test", "李梅", True),)
    assert pg_source.info.transaction_status == TransactionStatus.IDLE
    assert pg_source.autocommit is False
    assert pg_source.read_only is None


def test_summaries_are_computed_inside_postgresql_without_payload(
    pg_source: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed(pg_source)
    source = inspect.getsource(ranges_mod)
    assert "sha256(" in SUMMARY_SQL
    assert "hashlib" not in source
    assert "email" not in SUMMARY_SQL.split("SELECT", 2)[1]
    assert "display_name" not in SUMMARY_SQL.split("FROM", 1)[0]

    def _forbidden_sha256(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("client-side SHA-256 must not compute summaries")

    monkeypatch.setattr(hashlib, "sha256", _forbidden_sha256)
    with PostgresUserRangeReader(pg_source) as reader:
        summaries = reader.summaries()
    _assert_summary_shape(summaries)
    assert len(summaries) == 3
    for summary in summaries:
        assert not hasattr(summary, "email")
        assert not hasattr(summary, "rows")


def test_summaries_match_across_insertion_orders(
    pg_source: psycopg.Connection,
) -> None:
    _create_empty_source(pg_source)
    forward = tuple(sorted(SEED, key=lambda row: row[0]))
    reverse = tuple(reversed(forward))
    _insert_rows(pg_source, reverse)
    with PostgresUserRangeReader(pg_source) as reader:
        reverse_summaries = reader.summaries()
    _replace_rows(pg_source, SEED)
    with PostgresUserRangeReader(pg_source) as reader:
        seed_order_summaries = reader.summaries()
    _replace_rows(pg_source, forward)
    with PostgresUserRangeReader(pg_source) as reader:
        forward_summaries = reader.summaries()
    assert reverse_summaries == seed_order_summaries == forward_summaries
    assert reverse_summaries == _expected_summaries(forward)


def test_empty_source_is_complete_summary_set(
    pg_source: psycopg.Connection,
) -> None:
    _create_empty_source(pg_source)
    with PostgresUserRangeReader(pg_source) as reader:
        summaries = reader.summaries()
        payload = reader.fetch_range(0)
    assert summaries == ()
    assert payload == ()
    assert pg_source.info.transaction_status == TransactionStatus.IDLE


def test_summary_query_failure_is_not_an_empty_result(
    pg_source: psycopg.Connection,
) -> None:
    with (
        pytest.raises(psycopg.Error),
        PostgresUserRangeReader(pg_source) as reader,
    ):
        reader.summaries()
    assert pg_source.info.transaction_status == TransactionStatus.IDLE
    assert pg_source.autocommit is False
    assert pg_source.read_only is None
    _create_empty_source(pg_source)
    with PostgresUserRangeReader(pg_source) as reader:
        assert reader.summaries() == ()


def test_range_membership_and_indexed_bounds(
    pg_source: psycopg.Connection,
) -> None:
    rows: tuple[UserRow, ...] = (
        (-10001, "a@example.test", "minus-10001", True),
        (-10000, "b@example.test", "minus-10000", False),
        (-1, "c@example.test", None, True),
        (0, "d@example.test", "", False),
        (9999, "e@example.test", "nine", True),
        (10000, "f@example.test", "ten-thousand", False),
        (BIGINT_MIN, "min@example.test", "signed min", False),
        (BIGINT_MAX, "max@example.test", "signed max", True),
        (SPARSE_ID, "mei@example.test", "李梅", True),
    )
    _create_empty_source(pg_source)
    _insert_rows(pg_source, rows)
    expected_membership = {
        -10001: -2,
        -10000: -1,
        -1: -1,
        0: 0,
        9999: 0,
        10000: 1,
        BIGINT_MIN: -922337203685478,
        BIGINT_MAX: 922337203685477,
        SPARSE_ID: 900719925474,
    }
    expected_bounds = {
        -2: (-20000, -10001),
        -1: (-10000, -1),
        0: (0, 9999),
        1: (10000, 19999),
        -922337203685478: (BIGINT_MIN, -9223372036854770001),
        922337203685477: (9223372036854770000, BIGINT_MAX),
        900719925474: (9007199254740000, 9007199254749999),
    }
    with PostgresUserRangeReader(pg_source) as reader:
        summaries = reader.summaries()
        fetched = {
            summary.range_id: reader.fetch_range(summary.range_id)
            for summary in summaries
        }
    assert [summary.range_id for summary in summaries] == sorted(
        expected_bounds
    )
    assert summaries == _expected_summaries(rows)
    seen_ids: set[int] = set()
    for range_id, payload in fetched.items():
        lower, upper = expected_bounds[range_id]
        assert payload
        for row in payload:
            seen_ids.add(row[0])
            assert expected_membership[row[0]] == range_id
            assert lower <= row[0] <= upper
        assert [row[0] for row in payload] == sorted(row[0] for row in payload)
    assert seen_ids == set(expected_membership)

    with pg_source.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("SET LOCAL enable_seqscan = off")
        cur.execute(
            "EXPLAIN (FORMAT TEXT) " + RANGE_PAYLOAD_SQL,
            expected_bounds[0],
        )
        plan = "\n".join(str(row[0]) for row in cur.fetchall())
    pg_source.rollback()
    assert "user_pkey" in plan
    assert "Index" in plan
    assert "id >= " in RANGE_PAYLOAD_SQL
    assert "id <= " in RANGE_PAYLOAD_SQL


def test_near_extreme_bucket_boundaries_match_summary_and_payload(
    pg_source: psycopg.Connection,
) -> None:
    rows: tuple[UserRow, ...] = (
        (
            9223372036854770000 - 1,
            "pos-below@example.test",
            "below-positive-boundary",
            True,
        ),
        (
            9223372036854770000,
            "pos-boundary@example.test",
            "positive-boundary",
            False,
        ),
        (
            -9223372036854770000 - 1,
            "neg-below@example.test",
            "below-negative-boundary",
            True,
        ),
        (
            -9223372036854770000,
            "neg-boundary@example.test",
            None,
            False,
        ),
    )
    expected_membership = {
        9223372036854769999: 922337203685476,
        9223372036854770000: 922337203685477,
        -9223372036854770001: -922337203685478,
        -9223372036854770000: -922337203685477,
    }
    _create_empty_source(pg_source)
    _insert_rows(pg_source, rows)
    with PostgresUserRangeReader(pg_source) as reader:
        summaries = reader.summaries()
        fetched = {
            summary.range_id: reader.fetch_range(summary.range_id)
            for summary in summaries
        }
    assert summaries == _expected_summaries(rows)
    assert [summary.range_id for summary in summaries] == [
        -922337203685478,
        -922337203685477,
        922337203685476,
        922337203685477,
    ]
    assert [summary.source_count for summary in summaries] == [1, 1, 1, 1]
    seen_ids: set[int] = set()
    for range_id, payload in fetched.items():
        assert len(payload) == 1
        user_id = payload[0][0]
        seen_ids.add(user_id)
        assert expected_membership[user_id] == range_id
        matching = next(item for item in summaries if item.range_id == range_id)
        assert matching.source_sha256 == digest_range(payload)
        assert matching.source_count == len(payload)
    assert seen_ids == set(expected_membership)


def test_sparse_key_does_not_enumerate_gap_ranges(
    pg_source: psycopg.Connection,
) -> None:
    rows: tuple[UserRow, ...] = (
        (0, "sam@example.test", "", True),
        (SPARSE_ID, "mei@example.test", "李梅", True),
    )
    _create_empty_source(pg_source)
    _insert_rows(pg_source, rows)
    with PostgresUserRangeReader(pg_source) as reader:
        summaries = reader.summaries()
    assert [summary.range_id for summary in summaries] == [0, 900719925474]
    assert len(summaries) == 2


def test_value_mutations_change_only_their_own_range(
    pg_source: psycopg.Connection,
) -> None:
    base: tuple[UserRow, ...] = (
        (1, "one@example.test", None, True),
        (2, "two@example.test", "keep", False),
        (10000, "other@example.test", "other-range", True),
    )
    _create_empty_source(pg_source)
    _insert_rows(pg_source, base)
    with PostgresUserRangeReader(pg_source) as reader:
        baseline = {item.range_id: item for item in reader.summaries()}

    mutations: tuple[tuple[str, tuple[object, ...], tuple[UserRow, ...]], ...] = (
        (
            "null-to-empty",
            ("UPDATE public.\"user\" SET display_name = %s WHERE id = %s", ("", 1)),
            (
                (1, "one@example.test", "", True),
                (2, "two@example.test", "keep", False),
                (10000, "other@example.test", "other-range", True),
            ),
        ),
        (
            "trailing-space",
            (
                "UPDATE public.\"user\" SET display_name = %s WHERE id = %s",
                ("keep ", 2),
            ),
            (
                (1, "one@example.test", None, True),
                (2, "two@example.test", "keep ", False),
                (10000, "other@example.test", "other-range", True),
            ),
        ),
        (
            "unicode",
            (
                "UPDATE public.\"user\" SET display_name = %s WHERE id = %s",
                ("Zoë", 1),
            ),
            (
                (1, "one@example.test", "Zoë", True),
                (2, "two@example.test", "keep", False),
                (10000, "other@example.test", "other-range", True),
            ),
        ),
        (
            "column-boundary",
            (
                (
                    'UPDATE public."user" SET email = %s, display_name = %s '
                    "WHERE id = %s"
                ),
                ("one@example.tes", "tkeep", 2),
            ),
            (
                (1, "one@example.test", None, True),
                (2, "one@example.tes", "tkeep", False),
                (10000, "other@example.test", "other-range", True),
            ),
        ),
        (
            "boolean",
            (
                "UPDATE public.\"user\" SET active = %s WHERE id = %s",
                (True, 2),
            ),
            (
                (1, "one@example.test", None, True),
                (2, "two@example.test", "keep", True),
                (10000, "other@example.test", "other-range", True),
            ),
        ),
        (
            "key-change",
            (
                "UPDATE public.\"user\" SET id = %s WHERE id = %s",
                (3, 1),
            ),
            (
                (2, "two@example.test", "keep", False),
                (3, "one@example.test", None, True),
                (10000, "other@example.test", "other-range", True),
            ),
        ),
    )

    for _label, (sql, params), expected_rows in mutations:
        _replace_rows(pg_source, base)
        _execute(pg_source, sql, params)
        pg_source.commit()
        with PostgresUserRangeReader(pg_source) as reader:
            current = {item.range_id: item for item in reader.summaries()}
        assert current[0] != baseline[0]
        assert current[1] == baseline[1]
        assert current == {
            item.range_id: item for item in _expected_summaries(expected_rows)
        }


def test_snapshot_hides_later_commit_until_next_run(
    pg_source: psycopg.Connection,
) -> None:
    seed(pg_source)
    writer = _second_connection(pg_source)
    try:
        with PostgresUserRangeReader(pg_source) as reader:
            first = reader.summaries()
            original = reader.fetch_range(0)
            _execute(
                writer,
                'UPDATE public."user" SET display_name = %s WHERE id = %s',
                ("changed-after-summary", 42),
            )
            writer.commit()
            same_snapshot = reader.fetch_range(0)
            same_summaries = reader.summaries()
        assert same_snapshot == original
        assert same_summaries == first
        ada = next(row for row in same_snapshot if row[0] == 42)
        assert ada == (42, "ada@example.test", "Ada O'Neil", True)

        with PostgresUserRangeReader(pg_source) as reader:
            next_rows = reader.fetch_range(0)
            next_summaries = reader.summaries()
        updated = next(row for row in next_rows if row[0] == 42)
        assert updated == (
            42,
            "ada@example.test",
            "changed-after-summary",
            True,
        )
        assert next_summaries != first
        assert next_summaries == _expected_summaries(_source_rows(pg_source))
    finally:
        writer.close()


def test_reader_rejects_non_idle_source_and_preserves_caller_work(
    pg_source: psycopg.Connection,
) -> None:
    seed(pg_source)
    _execute(
        pg_source,
        """
        INSERT INTO public."user" (id, email, display_name, active)
        VALUES (%s, %s, %s, %s)
        """,
        (99, "sentinel@example.test", "uncommitted", True),
    )
    assert pg_source.info.transaction_status == TransactionStatus.INTRANS
    with (
        pytest.raises(IdleSourceRequired, match="idle source connection"),
        PostgresUserRangeReader(pg_source) as reader,
    ):
        reader.summaries()
    assert pg_source.info.transaction_status == TransactionStatus.INTRANS
    with pg_source.cursor() as cur:
        cur.execute(
            'SELECT id, display_name FROM public."user" WHERE id = %s',
            (99,),
        )
        row = cur.fetchone()
    assert row == (99, "uncommitted")
    pg_source.rollback()
    assert _source_rows(pg_source) == tuple(sorted(SEED, key=lambda item: item[0]))


def test_failure_restores_idle_connection_and_settings(
    pg_source: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed(pg_source)
    previous_autocommit = pg_source.autocommit
    previous_isolation = pg_source.isolation_level
    previous_read_only = pg_source.read_only
    monkeypatch.setattr(ranges_mod, "SUMMARY_SQL", "SELECT 1 / 0")
    with (
        pytest.raises(psycopg.Error),
        PostgresUserRangeReader(pg_source) as reader,
    ):
        reader.summaries()
    assert pg_source.info.transaction_status == TransactionStatus.IDLE
    assert pg_source.autocommit is previous_autocommit
    assert pg_source.isolation_level == previous_isolation
    assert pg_source.read_only is previous_read_only
    monkeypatch.undo()
    with PostgresUserRangeReader(pg_source) as reader:
        summaries = reader.summaries()
    assert summaries == _expected_summaries(
        tuple(sorted(SEED, key=lambda row: row[0]))
    )


def test_queries_require_open_snapshot(pg_source: psycopg.Connection) -> None:
    seed(pg_source)
    reader = PostgresUserRangeReader(pg_source)
    with pytest.raises(SnapshotRequired, match="open"):
        reader.summaries()
    with pytest.raises(SnapshotRequired, match="open"):
        reader.fetch_range(0)


def _show_standard_conforming_strings(conn: psycopg.Connection) -> str:
    with conn.cursor() as cur:
        cur.execute("SHOW standard_conforming_strings")
        row = cur.fetchone()
    conn.rollback()
    assert row is not None
    return str(row[0])


def _set_standard_conforming_strings(
    conn: psycopg.Connection, value: str
) -> None:
    if value not in {"on", "off"}:
        raise AssertionError(f"unexpected standard_conforming_strings {value}")
    with conn.cursor() as cur:
        cur.execute(f"SET standard_conforming_strings = {value}")
    conn.commit()


@pytest.mark.parametrize("setting", ["on", "off"])
def test_summaries_ignore_standard_conforming_strings(
    pg_source: psycopg.Connection,
    setting: str,
) -> None:
    seed(pg_source)
    previous = _show_standard_conforming_strings(pg_source)
    expected = _expected_summaries(tuple(sorted(SEED, key=lambda row: row[0])))
    try:
        _set_standard_conforming_strings(pg_source, setting)
        assert _show_standard_conforming_strings(pg_source) == setting
        with PostgresUserRangeReader(pg_source) as reader:
            summaries = reader.summaries()
            payload = reader.fetch_range(0)
        assert summaries == expected
        assert payload == (
            (0, "sam@example.test", "", True),
            (42, "ada@example.test", "Ada O'Neil", True),
        )
        assert _show_standard_conforming_strings(pg_source) == setting
        assert pg_source.info.transaction_status == TransactionStatus.IDLE
    finally:
        _set_standard_conforming_strings(pg_source, previous)
        assert _show_standard_conforming_strings(pg_source) == previous


def test_module_documents_encoding_scope_sql_and_memory() -> None:
    text = Path(ranges_mod.__file__).read_text(encoding="utf-8")
    assert "pg-user-v1" in text
    assert "signed-bigint-floor-div-10000" in text
    assert "MaxAllocSize" in text
    assert "sha256" in text
    assert "REPEATABLE READ READ ONLY" in text
    assert "exclusively" in text
    assert "standard_conforming_strings" in text
    assert "decode(" in SUMMARY_SQL
    assert "string_agg(" in SUMMARY_SQL
    assert "encode(" not in SUMMARY_SQL
    assert "numeric" not in SUMMARY_SQL
    assert encode_range(((0, "sam@example.test", "", True),)).hex() == _SAM_ROW_HEX
