from unittest.mock import MagicMock

import pytest

from tests.integration.range_experiments import _fixture, _traffic
from tollipon.audit import AuditResult, _compare
from tollipon.sqlserver_ranges import _summaries


def test_ordered_audit_exhausts_both_streams():
    left = [(1, "é", None, False), (2, "x", "", True), (4, "y", "", False)]
    right = [(0, "", None, True), (1, "e\u0301", None, False), (2, "x", None, True)]
    assert _compare(iter(left), iter(right)) == AuditResult((4,), (1, 2), (0,))
    assert _compare(iter([]), iter(left)) == AuditResult((), (), (1, 2, 4))
    assert _compare(iter(left), iter(left)) == AuditResult((), (), ())


def test_complete_enumeration_requires_positive_evidence():
    db = MagicMock()
    cur = db.cursor.return_value.__enter__.return_value
    cur.fetchall.return_value = [(None, None, None, None, 0)]
    assert _summaries(db) == {}
    for partial in (
        [],
        [(1, bytes(32), 2, 1, 1)],
        [(1, bytes(32), 1, 1, 2)],
        [(1, bytes(32), 1, 1, 2)] * 2,
        [(1, b"", 1, 1, 1)],
    ):
        cur.fetchall.return_value = partial
        with pytest.raises(ValueError):
            _summaries(db)


def test_traffic_includes_large_text_and_sparse_groups():
    rows = _fixture()
    fixed = _traffic(rows, [0], 10000)
    assert fixed["summaries"] == 19 and fixed["payload_rows"] == 128
    assert _traffic(rows, [], 10000)["payload_bytes"] == 0
    assert (
        _traffic(rows, [0], 1)["payload_bytes"] == 9 + len(b"0@example.test") + 3 * 5462
    )
    assert 1 < _traffic(rows, [0], 1000)["payload_rows"] < 128
