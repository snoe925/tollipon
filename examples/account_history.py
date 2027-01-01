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
