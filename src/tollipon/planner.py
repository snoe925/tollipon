"""Pure calendar planning. The caller owns the clock, source view and coverage."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from types import MappingProxyType
from typing import Literal

from .policies import ByDate, TablePolicy


@dataclass(frozen=True, slots=True)
class Checked:
    """Last committed source view. Seed checks never consume history quota."""

    at: datetime
    charged: bool = False


@dataclass(frozen=True, slots=True)
class Coverage:
    """A snapshot for one replica. None means the seed is still incomplete."""

    policy: TablePolicy
    completed_through: date | None
    checks: Mapping[date, Checked] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "checks", MappingProxyType(dict(self.checks)))


@dataclass(frozen=True, slots=True)
class DateCheck:
    """One candidate. Only charge a budgeted check after a successful commit."""

    day: date
    reason: Literal["seed", "new", "due", "overdue", "catch_up", "rotate", "manual"]
    deadline: datetime | None = None
    charged: bool = False


@dataclass(frozen=True, slots=True)
class DatePlan:
    """Remaining quota assumes every selected check succeeds."""

    as_of: datetime
    bootstrap: bool
    selected: tuple[DateCheck, ...]
    deferred: tuple[DateCheck, ...]
    excluded: tuple[date, ...]
    excluded_before: date | None
    history_dates: int
    history_used: int
    history_remaining: int
    rotation_days: int
    insufficient_capacity: bool


def _utc(value: datetime) -> datetime:
    if type(value) is not datetime or value.utcoffset() != timedelta(0):
        raise ValueError("expected a timezone-aware UTC datetime")
    return value.astimezone(UTC)


def _date(value: date, today: date) -> None:
    if type(value) is not date or value > today:
        raise ValueError("expected a calendar date no later than the source date")


def _first_day(
    policy: TablePolicy,
    coverage: Coverage,
    as_of: datetime,
    source_min: date | None,
    source_max: date | None,
) -> date | None:
    """Include saved dates even when the source shrinks or becomes empty."""
    today = as_of.date()
    if coverage.policy != policy:
        raise ValueError("policy changed, rebootstrap required")
    start = policy.refresh.history_start
    if start is not None:
        _date(start, today)
    if coverage.completed_through is not None:
        _date(coverage.completed_through, today)
    first = None
    if (source_min is None) != (source_max is None):
        raise ValueError("supply both source bounds or neither")
    if source_min is not None and source_max is not None:
        _date(source_min, today)
        _date(source_max, today)
        if source_min > source_max:
            raise ValueError("reversed source bounds")
        if start is None or source_max >= start:
            first = max(source_min, start) if start else source_min
    for day, check in coverage.checks.items():
        _date(day, today)
        if not isinstance(check, Checked):
            raise TypeError("expected a Checked record for each covered date")
        if start and day < start:
            raise ValueError("coverage predates policy, rebootstrap required")
        when = _utc(check.at)
        if when > as_of or day > when.date() or type(check.charged) is not bool:
            raise ValueError("invalid committed check")
        if first is None or day < first:
            first = day
    return first


def _candidate(
    rule: ByDate,
    day: date,
    as_of: datetime,
    previous: date,
    check: Checked | None,
    history: bool,
) -> DateCheck | None:
    if check is None:
        return DateCheck(day, "new", charged=history)
    today = as_of.date()
    checked = _utc(check.at)
    if history and checked.date() == today:
        return None
    # The tier at the last check owns this deadline. Aging into a slower
    # tier must not postpone an outstanding correction.
    interval = rule.tier_for((checked.date() - day).days).every
    if interval is None:
        raise ValueError("no deadline for disabled history")
    try:
        deadline = checked + interval
    except OverflowError as exc:
        raise ValueError("deadline exceeds the datetime range") from exc
    if deadline <= as_of:
        return DateCheck(
            day, "due" if deadline == as_of else "overdue", deadline, history
        )

    # The latest missed window containing this day ends at min(today, day + N).
    # A committed check at or after that window already covers this unit.
    width = rule.tiers[0].through_day
    if width is not None:
        last_window = min(today.toordinal(), day.toordinal() + width)
        if last_window > max(previous, checked.date()).toordinal():
            return DateCheck(day, "catch_up", deadline, history)
    if history:
        return DateCheck(day, "rotate", deadline, True)
    return None


def _priority(item: DateCheck) -> tuple:
    return (item.reason == "rotate", item.deadline is not None, item.deadline, item.day)


def plan_dates(
    policy: TablePolicy,
    *,
    as_of: datetime,
    source_min: date | None,
    source_max: date | None,
    coverage: Coverage | None = None,
) -> DatePlan:
    """Plan a single invocation. Supply both bounds as None for an empty source.

    Only completed checks count. Dates outside the cutoff stay implicit.
    Deferred contains pending work, never speculative early rotations.
    """
    if not isinstance(policy.refresh, ByDate):
        raise TypeError("plan_dates requires a ByDate policy")
    as_of = _utc(as_of)
    today = as_of.date()
    if coverage is None:
        coverage = Coverage(policy, None)
    first = _first_day(policy, coverage, as_of, source_min, source_max)
    previous = coverage.completed_through
    rule = policy.refresh
    history = rule.tiers[-1]
    queues = {tier: [] for tier in rule.tiers}
    excluded = []
    used = history_dates = 0
    stop = today.toordinal() + 1
    for ordinal in range(first.toordinal() if first else stop, stop):
        day = date.fromordinal(ordinal)
        check = coverage.checks.get(day)
        tier = rule.tier_for((today - day).days)
        historical = tier == history
        if historical and tier.every is not None:
            history_dates += 1
            if check and check.charged and check.at.date() == today:
                used += 1
        if previous is None:
            if check is None:
                queues[tier].append(DateCheck(day, "seed"))
        elif tier.every is None:
            excluded.append(day)
        else:
            item = _candidate(rule, day, as_of, previous, check, historical)
            if item:
                queues[tier].append(item)

    budget = rule.history_dates_per_day or 0
    remaining = max(0, budget - used)
    rotation = (history_dates + budget - 1) // budget if budget else 0
    selected, deferred = [], []
    for tier, queue in queues.items():
        queue.sort(key=_priority)
        if tier == history and previous is not None:
            deferred = [item for item in queue[remaining:] if item.reason != "rotate"]
            queue = queue[:remaining]
            remaining -= len(queue)
        selected.extend(queue)
    return DatePlan(
        as_of=as_of,
        bootstrap=previous is None,
        selected=tuple(selected),
        deferred=tuple(deferred),
        excluded=tuple(excluded),
        excluded_before=rule.history_start,
        history_dates=history_dates,
        history_used=used,
        history_remaining=remaining,
        rotation_days=rotation,
        insufficient_capacity=bool(history.every and rotation > history.every.days),
    )
