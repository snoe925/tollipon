---
id: T013
depends_on: [T012]
capabilities: [uv, docker]
complexity: medium
risk: medium
---

# Interrupted apply and restart

Read the [checkpoint contract](../docs/source-checkpoints.md) and [user fixture](../docs/user-sync.md).

Add integration tests in `tests/integration/test_checkpoint_recovery.py`. Use test-side wrappers for failure injection. Close and reopen the real destination between attempts. Keep the original full-table rollback test.

## Acceptance

- Fail after a data write and again after checkpoint replacement before commit. In both cases restore prior data and progress together.
- Interrupt after one range commits. A fresh run skips it if still current and reapplies it if the source changed. Simulate lost commit acknowledgement.
- Abort summary enumeration midway. No range may be mistaken for empty. Then run against a genuinely empty table and verify metadata retirement and preserved replica rows.
- Check that a clean retry followed by a second run transfers zero payload rows on that second run.
