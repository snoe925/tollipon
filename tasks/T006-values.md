---
id: T006
depends_on: [T003]
capabilities: [uv, docker]
complexity: low
risk: low
---

# Value boundaries

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Own tests/integration/test_user_values.py. Use the independent cases in the spec. Include a new empty source producing an empty persisted table and a distinct single-field NULL to empty update.

## Acceptance

Check exact values and counts after reopening. Include -9223372036854775808 and 9223372036854775807. Preserve trailing spaces and Unicode without normalization.
