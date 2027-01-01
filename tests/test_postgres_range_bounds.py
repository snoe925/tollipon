"""Exact signed range membership and clipped BIGINT bounds."""

from __future__ import annotations

from tollipon.postgres_user_ranges import (
    BIGINT_MAX,
    BIGINT_MIN,
    clipped_range_bounds,
    range_id_for_key,
)

# Literal expectations, not derived from production helpers.
_MEMBERSHIP: tuple[tuple[int, int], ...] = (
    (-10001, -2),
    (-10000, -1),
    (-1, -1),
    (0, 0),
    (9999, 0),
    (10000, 1),
    (BIGINT_MIN, -922337203685478),
    (BIGINT_MAX, 922337203685477),
    (9007199254740993, 900719925474),
    (9223372036854770000 - 1, 922337203685476),
    (9223372036854770000, 922337203685477),
    (-9223372036854770000 - 1, -922337203685478),
    (-9223372036854770000, -922337203685477),
)

_BOUNDS: tuple[tuple[int, int, int], ...] = (
    (-2, -20000, -10001),
    (-1, -10000, -1),
    (0, 0, 9999),
    (1, 10000, 19999),
    (-922337203685478, BIGINT_MIN, -9223372036854770001),
    (922337203685477, 9223372036854770000, BIGINT_MAX),
    (922337203685476, 9223372036854760000, 9223372036854769999),
    (-922337203685477, -9223372036854770000, -9223372036854760001),
    (900719925474, 9007199254740000, 9007199254749999),
)


def test_range_membership_uses_floor_division() -> None:
    for user_id, expected_range in _MEMBERSHIP:
        assert range_id_for_key(user_id) == expected_range
    assert range_id_for_key(-1) == -1
    assert range_id_for_key(0) == 0
    assert (-1) // 10000 == -1
    assert 0 // 10000 == 0


def test_range_bounds_are_clipped_to_signed_bigint() -> None:
    for range_id, lower, upper in _BOUNDS:
        assert clipped_range_bounds(range_id) == (lower, upper)
    min_lower, min_upper = clipped_range_bounds(-922337203685478)
    max_lower, max_upper = clipped_range_bounds(922337203685477)
    assert min_lower == BIGINT_MIN
    assert min_upper == -9223372036854770001
    assert max_lower == 9223372036854770000
    assert max_upper == BIGINT_MAX
    assert min_lower >= BIGINT_MIN
    assert max_upper <= BIGINT_MAX
