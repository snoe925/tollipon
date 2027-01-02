"""Immutable Python policies. JSON is an optional transport for resolved values."""

import json
from dataclasses import dataclass
from datetime import date, timedelta

_SECOND = timedelta(seconds=1)


def _identifier(value: str) -> None:
    if type(value) is not str or not value.isidentifier():
        raise ValueError("expected a single, nonempty identifier")


def _integer(value: object, field: str, minimum: int) -> None:
    if type(value) is not int or value < minimum:
        raise ValueError(f"{field} must be an integer >= {minimum}")


@dataclass(frozen=True, slots=True)
class Tier:
    """Inclusive maximum age in days. Only the final tier can be disabled."""

    through_day: int | None
    every: timedelta | None

    def __post_init__(self) -> None:
        if self.through_day is not None:
            _integer(self.through_day, "through_day", 0)
        if self.every is None:
            if self.through_day is not None:
                raise ValueError("only the open tier can be disabled")
        elif (
            type(self.every) is not timedelta
            or self.every < _SECOND
            or self.every.microseconds
        ):
            raise ValueError("every must be a positive whole number of seconds")


@dataclass(frozen=True, slots=True)
class ByDate:
    """Calendar-day selection with a fixed, inclusive optional lower bound."""

    column: str
    tiers: tuple[Tier, ...]
    history_dates_per_day: int | None = None
    history_start: date | None = None

    def __post_init__(self) -> None:
        _identifier(self.column)
        if self.history_start is not None and type(self.history_start) is not date:
            raise ValueError("history_start must be a date without a time")
        if (
            type(self.tiers) is not tuple
            or not self.tiers
            or not all(type(t) is Tier for t in self.tiers)
        ):
            raise ValueError("tiers must be a nonempty tuple of Tier values")
        previous = -1
        for tier in self.tiers[:-1]:
            if tier.through_day is None or tier.through_day <= previous:
                raise ValueError("finite age bounds must be strictly increasing")
            previous = tier.through_day
        last = self.tiers[-1]
        if last.through_day is not None:
            raise ValueError("the last tier must be open")
        if last.every is None:
            if self.history_dates_per_day is not None:
                raise ValueError("omit the budget for disabled history")
        else:
            _integer(self.history_dates_per_day, "history_dates_per_day", 1)

    def tier_for(self, age: int) -> Tier:
        """Find the first tier covering this nonnegative age."""
        _integer(age, "age", 0)
        return next(
            t for t in self.tiers if t.through_day is None or age <= t.through_day
        )


@dataclass(frozen=True, slots=True)
class InsertsOnly:
    """Reread the last N integer values ending at the saved source maximum."""

    column: str
    overlap_ids: int = 0

    def __post_init__(self) -> None:
        _validate_id(self.column, self.overlap_ids)


def _validate_id(column, overlap):
    _identifier(column)
    _integer(overlap, "overlap_ids", 0)
    if overlap > 2**64:
        raise ValueError("overlap exceeds the signed BIGINT domain")


@dataclass(frozen=True, slots=True)
class ByModified:
    """Upsert changes since the previous source clock, including optional overlap."""

    column: str
    overlap: timedelta = timedelta(0)

    def __post_init__(self):
        _identifier(self.column)
        if type(self.overlap) is not timedelta or self.overlap < timedelta(0):
            raise ValueError("overlap must be a nonnegative timedelta")


@dataclass(frozen=True, slots=True)
class ById:
    """Discover keys by insertion ID. Carries no write semantics."""

    column: str
    overlap_ids: int = 0

    def __post_init__(self):
        _validate_id(self.column, self.overlap_ids)


@dataclass(frozen=True, slots=True)
class RecentDates:
    column: str
    days: int

    def __post_init__(self):
        _identifier(self.column)
        _integer(self.days, "days", 1)


@dataclass(frozen=True, slots=True, kw_only=True)
class Combined:
    modified: ByModified
    ids: ById
    recent: RecentDates
    on_conflict: str

    def __post_init__(self):
        if (type(self.modified), type(self.ids), type(self.recent)) != (
            ByModified,
            ById,
            RecentDates,
        ):
            raise TypeError("combine ByModified, ById and RecentDates discovery rules")
        if self.on_conflict != "upsert":
            raise ValueError("combined discovery requires explicit upsert")


def _encode(rule):
    if isinstance(rule, Combined):
        return {
            "kind": "combined",
            "modified": _encode(rule.modified),
            "ids": _encode(rule.ids),
            "recent": _encode(rule.recent),
            "on_conflict": rule.on_conflict,
        }
    if isinstance(rule, ByModified):
        return {
            "kind": "modified",
            "column": rule.column,
            "overlap_us": rule.overlap // timedelta(microseconds=1),
        }
    if isinstance(rule, RecentDates):
        return {"kind": "recent", "column": rule.column, "days": rule.days}
    if isinstance(rule, (ById, InsertsOnly)):
        return {
            "kind": "id" if isinstance(rule, ById) else "inserts_only",
            "column": rule.column,
            "overlap_ids": rule.overlap_ids,
        }
    return {
        "kind": "date",
        "column": rule.column,
        "history_start": rule.history_start.isoformat() if rule.history_start else None,
        "history_dates_per_day": rule.history_dates_per_day,
        "tiers": [
            {
                "through_day": t.through_day,
                "every_seconds": t.every // _SECOND if t.every else None,
            }
            for t in rule.tiers
        ],
    }


def _modified(obj):
    _fields(obj, {"kind", "column", "overlap_us"})
    us = obj["overlap_us"]
    _integer(us, "overlap_us", 0)
    if obj["kind"] != "modified" or us > timedelta.max // timedelta(microseconds=1):
        raise ValueError("invalid modification rule")
    return ByModified(obj["column"], timedelta(microseconds=us))


def _combined(obj):
    _fields(obj, {"kind", "modified", "ids", "recent", "on_conflict"})
    ids, recent = obj["ids"], obj["recent"]
    _fields(ids, {"kind", "column", "overlap_ids"})
    _fields(recent, {"kind", "column", "days"})
    if ids["kind"] != "id" or recent["kind"] != "recent":
        raise ValueError("expected ID and date discovery")
    return Combined(
        modified=_modified(obj["modified"]),
        ids=ById(ids["column"], ids["overlap_ids"]),
        recent=RecentDates(recent["column"], recent["days"]),
        on_conflict=obj["on_conflict"],
    )


@dataclass(frozen=True, slots=True)
class TablePolicy:
    """Ordered key and selection rules for one table, without credentials or state."""

    table: str
    key: tuple[str, ...]
    refresh: ByDate | InsertsOnly | ByModified | Combined

    def __post_init__(self) -> None:
        _identifier(self.table)
        if type(self.key) is not tuple or not self.key:
            raise ValueError("key must be a nonempty tuple of identifiers")
        for name in self.key:
            _identifier(name)
        if len(set(self.key)) != len(self.key):
            raise ValueError("duplicate key column")
        if type(self.refresh) not in (ByDate, InsertsOnly, ByModified, Combined):
            raise ValueError("unsupported table refresh policy")

    def to_json(self) -> str:
        """Canonical, versioned policy identity. No run state is included."""
        rule = self.refresh
        value = {
            "version": 1,
            "table": self.table,
            "key": self.key,
            "refresh": _encode(rule),
        }
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_json(cls, text: str) -> "TablePolicy":
        """Decode version 1 policies using the Python validators."""
        data = json.loads(text, object_pairs_hook=_unique_fields)
        _fields(data, {"version", "table", "key", "refresh"})
        if type(data["version"]) is not int or data["version"] != 1:
            raise ValueError("unsupported policy version")
        rule = data["refresh"]
        if type(data["key"]) is not list or not isinstance(rule, dict):
            raise ValueError("expected a key array and refresh object")
        if rule.get("kind") in ("modified", "combined"):
            decoded = _modified(rule) if rule["kind"] == "modified" else _combined(rule)
            return cls(data["table"], tuple(data["key"]), decoded)
        if rule.get("kind") == "inserts_only":
            _fields(rule, {"kind", "column"}, {"overlap_ids"})
            return cls(
                data["table"],
                tuple(data["key"]),
                InsertsOnly(rule["column"], rule.get("overlap_ids", 0)),
            )
        _fields(
            rule,
            {"kind", "column", "tiers"},
            {"history_start", "history_dates_per_day"},
        )
        if rule["kind"] != "date":
            raise ValueError("unsupported refresh kind")
        if type(rule["tiers"]) is not list:
            raise ValueError("key and tiers must be arrays")
        raw_start = rule.get("history_start")
        start = None
        if raw_start is not None:
            if type(raw_start) is not str:
                raise ValueError("history_start must be a date string")
            start = date.fromisoformat(raw_start)
            if start.isoformat() != raw_start:
                raise ValueError("history_start must use YYYY-MM-DD")
        tiers = []
        for item in rule["tiers"]:
            _fields(item, {"through_day", "every_seconds"})
            seconds = item["every_seconds"]
            if seconds is not None:
                _integer(seconds, "every_seconds", 1)
                if seconds > timedelta.max // _SECOND:
                    raise ValueError("interval exceeds timedelta range")
            tiers.append(
                Tier(
                    item["through_day"],
                    None if seconds is None else timedelta(seconds=seconds),
                )
            )
        return cls(
            table=data["table"],
            key=tuple(data["key"]),
            refresh=ByDate(
                column=rule["column"],
                tiers=tuple(tiers),
                history_dates_per_day=rule.get("history_dates_per_day"),
                history_start=start,
            ),
        )


def _unique_fields(pairs: list[tuple[str, object]]) -> dict:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON field")
    return result


def _fields(
    obj: object, required: set[str], optional: set[str] | frozenset[str] = frozenset()
) -> None:
    if not isinstance(obj, dict) or not required <= obj.keys() <= required | optional:
        raise ValueError("missing or unknown policy fields")
