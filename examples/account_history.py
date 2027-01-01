"""Example table policy for the account-history fixture."""

from datetime import timedelta

from tollipon.policies import ByDate, TablePolicy, Tier


def account_policy(table, *, minutes=15, history_start=None):
    return TablePolicy(
        table=table,
        key=("ReferenceDate", "AccountId"),
        refresh=ByDate(
            column="ReferenceDate",
            history_start=history_start,
            tiers=(
                Tier(through_day=7, every=timedelta(minutes=minutes)),
                Tier(through_day=30, every=timedelta(days=1)),
                Tier(through_day=None, every=timedelta(days=30)),
            ),
            history_dates_per_day=25,
        ),
    )


if __name__ == "__main__":
    from datetime import UTC, datetime

    from tollipon.planner import Checked, Coverage, plan_dates

    policy = account_policy("AccountHistory")
    start = datetime(2027, 1, 14, 10, tzinfo=UTC)
    first = start.date() - timedelta(days=729)
    checks = {}
    coverage = None
    for elapsed in (0, 14, 15, 1440):
        now = start + timedelta(minutes=elapsed)
        plan = plan_dates(
            policy,
            as_of=now,
            source_min=first,
            source_max=now.date(),
            coverage=coverage,
        )
        print(
            f"{now.isoformat()}  selected={len(plan.selected)}  "
            f"historical charges={sum(item.charged for item in plan.selected)}  "
            f"deferred={len(plan.deferred)}"
        )
        # Simulate all selected checks committing successfully.
        for item in plan.selected:
            checks[item.day] = Checked(now, charged=item.charged)
        coverage = Coverage(policy, now.date(), checks)
