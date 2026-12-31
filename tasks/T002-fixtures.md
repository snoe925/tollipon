---
id: T002
depends_on: []
capabilities: [git]
complexity: low
risk: low
---

# T002 fixtures

Read [the architecture](../docs/architecture.md) and [roadmap](../docs/roadmap.md).

Add portable JSON fixtures and expected ordered rows under tests/fixtures. Use integer strings for IDs to preserve extrema. Include negative, zero and signed 64-bit boundary keys, NULL, empty text, trailing spaces and Unicode. Supply initial, unchanged, one-insert plus one-update, and destination-only cases. Validate JSON syntax, unique numeric keys and expected change counts.
