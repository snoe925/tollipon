"""Calendar and retry examples use a fixed UTC source view and real policy objects."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from examples.account_history import account_policy

from tollipon.planner import Checked, Coverage, plan_dates
from tollipon.policies import ByDate, Tier

NOW = datetime(2027, 1, 14, 10, tzinfo=UTC)
TODAY = NOW.date()
DAY = timedelta(days=1)
TICK = timedelta(microseconds=1)
POLICY = account_policy("AccountHistory")


def ago(days):
    return TODAY - days * DAY


def run(checks, *, days=1, previous=TODAY, policy=POLICY, at=NOW):
    return plan_dates(
        policy,
        as_of=at,
        source_min=ago(days - 1),
        source_max=TODAY,
        coverage=Coverage(policy, previous, checks),
    )


def selected(plan):
    return {entry.day: entry for entry in plan.selected}


def budget(n):
    return replace(POLICY, refresh=replace(POLICY.refresh, history_dates_per_day=n))


def test_seed_and_reopen_without_quota():
    plan = run({}, previous=None, days=730)
    assert plan.bootstrap and len(plan.selected) == 730
    assert all(t.reason == "seed" and not t.charged for t in plan.selected)
    assert (plan.history_dates, plan.history_remaining, plan.rotation_days) == (
        699,
        25,
        28,
    )
    assert not plan.insufficient_capacity
    partial = {item.day: Checked(NOW) for item in plan.selected[:-1]}
    retry = run(partial, previous=None, days=730)
    assert retry.selected == plan.selected[-1:]
    checks = {item.day: Checked(NOW) for item in plan.selected}
    assert not run(checks, days=730).selected


def test_empty_source_and_deleted_dates():
    empty = {"as_of": NOW, "source_min": None, "source_max": None}
    initial = plan_dates(POLICY, **empty)
    assert initial.bootstrap and initial.selected == ()
    later = plan_dates(POLICY, **empty, coverage=Coverage(POLICY, TODAY))
    assert not later.bootstrap and not later.selected
    assert selected(run({}))[TODAY].reason == "new"
    gone = plan_dates(
        POLICY, **empty, coverage=Coverage(POLICY, TODAY, {ago(2): Checked(NOW - DAY)})
    )
    assert selected(gone)[ago(2)].reason == "overdue"


def test_boundaries():
    rule = POLICY.refresh
    assert [rule.tier_for(d).every for d in (0, 7, 8, 30, 31)] == [
        timedelta(minutes=15),
        timedelta(minutes=15),
        DAY,
        DAY,
        30 * DAY,
    ]
    zero = ByDate("D", (Tier(0, DAY), Tier(1, DAY), Tier(None, None)))
    assert [zero.tier_for(i) for i in range(3)] == list(zero.tiers)


@pytest.mark.parametrize(
    "age,interval", [(2, timedelta(minutes=15)), (10, DAY), (100, 30 * DAY)]
)
def test_exact_deadlines_and_early_rotation(age, interval):
    day = ago(age)
    checks = {ago(i): Checked(NOW - 2 * TICK) for i in range(age)}
    checks[day] = Checked(NOW - interval)
    before = selected(run(checks, at=NOW - TICK))
    if age == 100:
        assert before[day].reason == "rotate"
    else:
        assert day not in before
    due = selected(run(checks))[day]
    assert due.reason == "due" and due.deadline == NOW
    assert selected(run(checks, at=NOW + TICK))[day].reason == "overdue"


@pytest.mark.parametrize("age,interval", [(8, timedelta(minutes=15)), (31, DAY)])
def test_aging_preserves_outstanding_deadline(age, interval):
    day = ago(age)
    checked = NOW - DAY
    checks = {ago(i): Checked(NOW) for i in range(age)}
    checks[day] = Checked(checked)
    item = selected(run(checks))[day]
    assert item.deadline == checked + interval
    assert item.reason == ("due" if age == 31 else "overdue")


def test_catch_up_union_and_same_day_retry():
    # A recent window of seven previous dates plus 14 days of downtime.
    checks = {ago(i): Checked(NOW - 14 * DAY) for i in range(14, 21)}
    plan = run(checks, previous=ago(14), days=21)
    assert len(plan.selected) == 21
    assert set(selected(plan)) == {ago(i) for i in range(21)}
    assert min(selected(plan)).isoformat() == "2026-12-25"
    # A partially applied window doesn't force a second read of committed dates.
    checks.update({ago(i): Checked(NOW) for i in range(5)})
    retry = run(checks, previous=ago(14), days=21)
    assert set(selected(retry)) == {ago(i) for i in range(5, 21)}
    assert run({TODAY: Checked(NOW)}).selected == ()


def test_midnight_catch_up_before_deadline_and_overlap():
    at = NOW.replace(hour=0)
    checks = {ago(i): Checked(at - TICK) for i in range(1, 10)}
    plan = run(checks, previous=ago(1), days=10, at=at)
    assert len(plan.selected) == 8
    assert selected(plan)[TODAY].reason == "new"
    assert {i.day for i in plan.selected if i.reason == "catch_up"} == {
        ago(i) for i in range(1, 8)
    }
    assert ago(8) not in selected(plan)


def test_new_minimum_and_source_gaps():
    checks = {ago(i): Checked(NOW) for i in range(8)}
    plan = run(checks, days=11)
    assert [item.day for item in plan.selected] == [ago(10), ago(9), ago(8)]
    assert all(item.reason == "new" for item in plan.selected)


def test_cutoff_inclusive_even_on_catch_up():
    limited = account_policy("AccountHistory", history_start=ago(14))
    plan = run({}, days=730, policy=limited, previous=ago(14))
    assert set(selected(plan)) == {ago(i) for i in range(15)}
    assert plan.excluded_before == ago(14)
    assert not plan.deferred and not plan.excluded
    assert plan.history_used == plan.history_dates == 0
    assert plan.history_remaining == 25
    only_today = account_policy("AccountHistory", history_start=TODAY)
    assert list(selected(run({}, days=730, policy=only_today, previous=None))) == [
        TODAY
    ]
    old = {"as_of": NOW, "source_min": ago(700), "source_max": ago(50)}
    seed = plan_dates(limited, **old)
    assert seed.bootstrap and not seed.selected and seed.excluded_before == ago(14)
    later = plan_dates(limited, coverage=Coverage(limited, TODAY), **old)
    assert not later.selected and not later.deferred
    assert selected(run({}, policy=limited))[TODAY].reason == "new"


def test_disabled_only_after_seed():
    rule = ByDate(
        "ReferenceDate", (Tier(7, DAY), Tier(None, None)), history_start=ago(10)
    )
    off = replace(POLICY, refresh=rule)
    seed = run({}, days=100, policy=off, previous=None)
    assert len(seed.selected) == 11 and seed.excluded == ()
    plan = run({}, days=100, policy=off)
    assert set(selected(plan)) == {ago(i) for i in range(8)}
    assert plan.excluded == (ago(10), ago(9), ago(8))
    assert plan.excluded_before == ago(10)
    assert plan.history_remaining == 0 and not plan.insufficient_capacity


def test_history_quota_defers_only_pending_and_resets_at_midnight():
    policy = budget(2)
    checks = {ago(i): Checked(NOW) for i in range(31)}
    checks[ago(31)] = Checked(NOW, charged=True)
    checks[ago(40)] = Checked(NOW - 5 * DAY)
    plan = run(checks, days=41, policy=policy)
    assert (plan.history_used, plan.history_remaining) == (1, 0)
    assert list(selected(plan)) == [ago(39)]
    assert [c.day for c in plan.deferred] == [ago(i) for i in range(38, 31, -1)]
    checks[ago(39)] = Checked(NOW, charged=True)
    checks[ago(10)] = Checked(NOW - 2 * DAY)
    retry = run(checks, at=NOW + timedelta(hours=1), days=41, policy=policy)
    assert retry.history_used == 2 and retry.history_remaining == 0
    assert set(selected(retry)) == {ago(i) for i in [*range(8), 10]}
    assert retry.deferred == plan.deferred
    tomorrow = run(checks, at=NOW + DAY, days=41, policy=policy)
    assert tomorrow.history_used == 0
    assert [c.day for c in tomorrow.selected if c.charged] == [ago(38), ago(37)]


def test_earliest_deadlines_and_rotation_capacity():
    checks = {ago(i): Checked(NOW - DAY) for i in range(1, 730)}
    checks[ago(200)] = Checked(NOW - 40 * DAY)
    checks[ago(100)] = Checked(NOW - 15 * DAY)
    checks.pop(ago(90))
    plan = run(checks, days=730, policy=budget(20))
    history = [item for item in plan.selected if item.charged]
    assert (plan.history_dates, plan.rotation_days) == (699, 35)
    assert plan.insufficient_capacity and not plan.deferred
    assert len(history) == 20
    assert [(i.day, i.reason) for i in history[:5]] == [
        (ago(90), "new"),
        (ago(200), "overdue"),
        (ago(31), "due"),  # Checked yesterday in the daily tier.
        (ago(100), "rotate"),
        (ago(729), "rotate"),
    ]
    assert len(plan.selected) == 31 + 20


def test_snapshot_immutable_and_bound_to_policy():
    checks = {TODAY: Checked(NOW)}
    saved = Coverage(POLICY, TODAY, checks)
    checks.clear()
    kwargs = {"as_of": NOW, "source_min": TODAY, "source_max": TODAY, "coverage": saved}
    assert plan_dates(POLICY, **kwargs) == plan_dates(POLICY, **kwargs)
    assert saved.checks == {TODAY: Checked(NOW)}
    with pytest.raises(TypeError):
        saved.checks[TODAY] = Checked(NOW)
    with pytest.raises(ValueError, match="rebootstrap"):
        plan_dates(account_policy("AccountHistory", history_start=TODAY), **kwargs)


@pytest.mark.parametrize(
    "invalid",
    [
        {"as_of": NOW.replace(tzinfo=None)},
        {"source_min": None},
        {"source_max": None},
        {"source_min": NOW},
        {"source_max": TODAY + DAY},
        {"source_max": ago(1)},
        {"coverage": Coverage(POLICY, TODAY + DAY)},
        {"coverage": Coverage(POLICY, TODAY, {TODAY: Checked(NOW + TICK)})},
        {"coverage": Coverage(POLICY, TODAY, {TODAY: Checked(NOW - DAY)})},
        {"policy": account_policy("AccountHistory", history_start=TODAY + DAY)},
    ],
)
def test_reject_invalid_boundaries(invalid):
    kwargs = {"policy": POLICY, "as_of": NOW, "source_min": TODAY, "source_max": TODAY}
    with pytest.raises(ValueError):
        plan_dates(**(kwargs | invalid))


def test_month_of_daily_runs_with_growing_history_and_replay():
    policy = POLICY
    first = ago(729)
    checks = {}
    coverage = None
    touched = set()
    initial_history = {ago(i) for i in range(31, 730)}
    for offset in range(31):
        at = NOW + offset * DAY
        args = {"as_of": at, "source_min": first, "source_max": at.date()}
        plan = plan_dates(policy, coverage=coverage, **args)
        assert not plan.deferred
        assert len(plan.selected) == len(selected(plan))
        if offset:
            charged = {item.day for item in plan.selected if item.charged}
            # One date enters history each day with a pending daily check.
            assert len(charged) == 25
            assert at.date() - 31 * DAY in charged
            touched.update(charged & initial_history)
            assert len(touched) == min(24 * offset, 699)
        for item in plan.selected:
            checks[item.day] = Checked(at, charged=item.charged)
        coverage = Coverage(policy, at.date(), checks)
        replay = plan_dates(policy, coverage=coverage, **args)
        assert not replay.selected
        assert replay.history_used == (25 if offset else 0)
    assert touched == initial_history


def test_quota_blocks_history_during_long_outage_but_never_recent_dates():
    plan = run({}, days=80, previous=ago(79), policy=budget(1))
    assert set(selected(plan)) == {ago(i) for i in range(31)} | {ago(79)}
    assert len(plan.deferred) == 48
    assert all(item.reason == "new" for item in plan.deferred)


def test_cutoff_rejects_incompatible_coverage_even_with_empty_source():
    limited = account_policy("AccountHistory", history_start=ago(14))
    with pytest.raises(ValueError, match="predates"):
        plan_dates(
            limited,
            as_of=NOW,
            source_min=None,
            source_max=None,
            coverage=Coverage(limited, TODAY, {ago(15): Checked(NOW)}),
        )
