"""Python policies for AccountChange. Use the same source mapping with either policy."""

from datetime import timedelta

from tollipon.policies import ById, ByModified, Combined, RecentDates, TablePolicy


def change_policy(*, combined=False):
    rule = ByModified("ModifiedAt", overlap=timedelta(minutes=30))
    if combined:
        rule = Combined(
            modified=rule,
            ids=ById("EventId", overlap_ids=2),
            recent=RecentDates("ReferenceDate", days=8),
            on_conflict="upsert",
        )
    return TablePolicy("AccountChange", ("ReferenceDate", "AccountId"), rule)


if __name__ == "__main__":
    print(change_policy(combined=True).to_json())
