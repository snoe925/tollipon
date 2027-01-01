"""Public policy construction and untrusted JSON input."""

import json
from dataclasses import FrozenInstanceError, replace
from datetime import date, datetime, timedelta

import pytest
from examples.account_history import account_policy

from tollipon.policies import ByDate, TablePolicy, Tier

DAY = timedelta(days=1)
RULE = ByDate("When", (Tier(3, DAY), Tier(None, 30 * DAY)), 25)
POLICY = TablePolicy("History", ("When", "Account"), RULE)


def test_documented_factory_and_cutoff():
    policies = [account_policy("AccountHistory", minutes=n) for n in (15, 45)]
    assert policies[0] == account_policy("AccountHistory")
    assert policies[0] != policies[1]
    assert policies[1].refresh.tiers[0].every == timedelta(minutes=45)
    limited = account_policy("AccountHistory", history_start=date(2026, 12, 3))
    assert limited.refresh.history_start == date(2026, 12, 3)
    assert limited != policies[0]
    assert TablePolicy.from_json(limited.to_json()) == limited
    with pytest.raises(FrozenInstanceError):
        limited.refresh.column = "Changed"


@pytest.mark.parametrize("name", ["", " ", " a", "a.b", "a\x00b", None, 0, True])
def test_bad_identifiers(name):
    with pytest.raises(ValueError):
        replace(POLICY, table=name)
    with pytest.raises(ValueError):
        replace(POLICY, key=("Name", name))
    with pytest.raises(ValueError):
        replace(RULE, column=name)


@pytest.mark.parametrize("key", [(), "Id", ["Id"], ("Id", "Id")])
def test_bad_key(key):
    with pytest.raises(ValueError):
        replace(POLICY, key=key)


@pytest.mark.parametrize("end", [-1, 0.5, True])
def test_bad_age(end):
    with pytest.raises(ValueError):
        Tier(end, DAY)


@pytest.mark.parametrize(
    "interval", [None, True, 1, -DAY, timedelta(), DAY + timedelta(microseconds=1)]
)
def test_bad_interval(interval):
    with pytest.raises(ValueError):
        Tier(7, interval)


@pytest.mark.parametrize(
    "tiers",
    [
        (),
        (Tier(1, DAY),),
        (Tier(None, DAY), Tier(None, DAY)),
        (Tier(1, DAY), Tier(1, DAY), Tier(None, DAY)),
        (Tier(5, DAY), Tier(3, DAY), Tier(None, DAY)),
        ("tier",),
    ],
)
def test_bad_tiers(tiers):
    with pytest.raises(ValueError):
        replace(RULE, tiers=tiers)


@pytest.mark.parametrize("budget", [None, True, 2.5, 0, -1])
def test_bad_budget(budget):
    with pytest.raises(ValueError):
        replace(RULE, history_dates_per_day=budget)


def test_disabled_history_and_date_types():
    off = ByDate("When", (Tier(0, DAY), Tier(None, None)))
    assert TablePolicy.from_json(replace(POLICY, refresh=off).to_json()).refresh == off
    with pytest.raises(ValueError):
        replace(off, history_dates_per_day=1)
    for value in ("2026-01-01", datetime(2026, 1, 1)):
        with pytest.raises(ValueError):
            replace(off, history_start=value)


def test_canonical_identity_and_units():
    wire = POLICY.to_json()
    data = json.loads(wire)
    assert data["refresh"]["tiers"][0]["every_seconds"] == 86400
    del data["refresh"]["history_start"]
    reordered = json.dumps(dict(reversed(data.items())), indent=4)
    assert TablePolicy.from_json(reordered).to_json() == wire
    assert replace(POLICY, key=POLICY.key[::-1]).to_json() != wire
    assert (
        replace(POLICY, refresh=replace(RULE, history_dates_per_day=1)).to_json()
        != wire
    )


@pytest.mark.parametrize(
    "path,value",
    [
        ("version", 2),
        ("version", True),
        ("version", 1.0),
        ("key", "id"),
        ("unknown", None),
        ("refresh.kind", "function"),
        ("refresh.extra", "bad"),
        ("refresh.tiers", {}),
        ("refresh.history_dates_per_day", False),
        ("refresh.history_start", "2026-02-29"),
        ("refresh.history_start", "20270101"),
        ("refresh.history_start", "2027-01-01T12:00"),
        ("refresh.history_start", 1),
        ("tier.through_day", False),
        ("tier.every_seconds", 0.5),
        ("tier.every_seconds", -1),
        ("tier.every_seconds", True),
        ("tier.every_seconds", 10**30),
        ("tier.unknown", 1),
    ],
)
def test_bad_wire_values(path, value):
    data = json.loads(POLICY.to_json())
    section, _, field = path.rpartition(".")
    {"": data, "refresh": data["refresh"], "tier": data["refresh"]["tiers"][0]}[
        section
    ][field] = value
    with pytest.raises(ValueError):
        TablePolicy.from_json(json.dumps(data))


def test_duplicate_and_missing_fields():
    wire = POLICY.to_json()
    with pytest.raises(ValueError, match="duplicate"):
        TablePolicy.from_json(wire.replace('"column":', '"column":"Other","column":'))
    with pytest.raises(ValueError):
        TablePolicy.from_json(wire.replace('"table":"History",', ""))
