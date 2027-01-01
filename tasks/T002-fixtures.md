---
id: T002
depends_on: []
capabilities: [uv]
complexity: low
risk: low
---

# Independent expected rows

Read the [test specification](../docs/user-sync.md) and [API contract](../docs/architecture.md).

Own tests/integration/user_cases.py and tests/integration/test_user_cases.py. Define SEED, AFTER_CHANGE and NEW_USER as typed tuples or collections of tuples per the spec. Provide seed(conn) and mutate(conn) using bound parameters and explicit commits. Keep imports independent of production and database drivers.

## Acceptance

Test literal expected order, counts, distinct NULL and empty string, and preservation of the large integer. Validate without Docker. Use package markers for unambiguous test helper imports.
