# Planning and independent review

GitHub is the project record: Markdown documents define decisions and acceptance criteria; issues track executable work and ownership; PRs and CI record implementation evidence.

## Responsibilities (agreed 2027-01-01)

- **Project owner:** sets the product direction, priorities and consequential architecture decisions through frequent agile discussions.
- **Planning lead (Dot):** maintains the roadmap, small well-scoped tasks, decision records and review notes; independently reviews implementation at least daily. Opens follow-up issues for actionable defects or missing acceptance criteria. Does not write implementation code or merge code.
- **Implementation lead (Grok):** executes ready tasks, coordinates implementation agents as appropriate, writes and tests code, and owns code merges. Preserve the acceptance criteria and independent review expectations in [AGENTS.md](../AGENTS.md).

Keep the workflow provider-neutral: task and decision records are GitHub Markdown, never dependent on a particular agent runtime. Discuss uncertain direction with the owner before converting it into a binding decision. Record proposals separately from approved decisions. Use [task format](task-format.md) and [roadmap](roadmap.md); existing claims and PRs must be checked before dispatching another implementation.

## Review log

### 2027-01-01 — Initial baseline

- Reviewed main through [`4b39270`](https://github.com/snoe925/tollipon/commit/4b39270b5f78e9c56ad3785092de8eea0b258eb5).
- T002 merged in [PR #3](https://github.com/snoe925/tollipon/pull/3). Reviewed the fixture helpers and independent tests against the [specification](user-sync.md): literal data, order, NULL versus empty text, 64-bit integer precision, bound SQL values and explicit commits match. No blocking review finding.
- Main CI reports success ([run](https://github.com/snoe925/tollipon/actions/runs/53156837087)); PR reports nine passing tests and explicitly skips real database integration. This does not establish the first milestone.
- T001 is the next dependency, now tracked by [issue #4](https://github.com/snoe925/tollipon/issues/4). The fixture must supply a fresh connection and leave table creation to T002's `seed(conn)`. Preserve the integration marker already added by T002. After T001, prioritize T003 and run T008 in parallel.
- No new product architecture decisions. The [one-way replication decision](decisions/0001-one-way-replication.md) and [checkpoint contract](source-checkpoints.md) remain authoritative.

**Review checkpoint (implementation):** `4b39270b5f78e9c56ad3785092de8eea0b258eb5`

Future reviews should compare from the last reviewed implementation SHA, record actual test/CI evidence (including what was not run), link findings to issues, and update the checkpoint. Do not create duplicate tasks or count documentation-only log updates as implementation progress.
