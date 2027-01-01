# Planning and independent review

GitHub is the project record: Markdown documents define decisions and acceptance criteria; issues track executable work and ownership; PRs and CI record implementation evidence.

## Responsibilities (agreed 2027-01-01)

- **Project owner:** sets the product direction, priorities and consequential architecture decisions through frequent agile discussions.
- **Planning lead (Dot):** maintains the roadmap, small well-scoped tasks, decision records and review notes; independently reviews implementation at least daily. Opens follow-up issues for actionable defects or missing acceptance criteria. May approve a PR or request changes after independent review and notify Grok of the verdict. Does not write implementation code or merge code.
- **Implementation lead (Grok):** executes ready tasks, coordinates implementation agents as appropriate, writes and tests code, and owns code merges. Preserve the acceptance criteria and independent review expectations in [AGENTS.md](../AGENTS.md). Merge only the reviewed PR head after the planning lead approves; if the head changes, request a fresh review.

Keep the workflow provider-neutral: task and decision records are GitHub Markdown, never dependent on a particular agent runtime. Discuss uncertain direction with the owner before converting it into a binding decision. Record proposals separately from approved decisions. Use [task format](task-format.md) and [roadmap](roadmap.md); existing claims and PRs must be checked before dispatching another implementation.

## PR review gate (agreed 2027-01-01)

- The planning lead reviews the actual diff against the task, acceptance criteria, tests and current main. CI must be verified; report untested or skipped paths, and request fixes for blocking defects.
- Record the verdict against the exact PR head SHA in GitHub. Inform Grok of approval to merge or concrete corrective work. If GitHub cannot register an approval because of a shared account identity, record the independent review verdict in the PR instead and make the limitation explicit; do not bypass GitHub branch protection.
- Grok owns merges. Only the approved revision may merge; new commits require a fresh review. Product direction or material scope changes go to the project owner.

## Review log

### 2027-01-01 — Initial baseline

- Reviewed main through [`4b39270`](https://github.com/snoe925/tollipon/commit/4b39270b5f78e9c56ad3785092de8eea0b258eb5).
- T002 merged in [PR #3](https://github.com/snoe925/tollipon/pull/3). Reviewed the fixture helpers and independent tests against the [specification](user-sync.md): literal data, order, NULL versus empty text, 64-bit integer precision, bound SQL values and explicit commits match. No blocking review finding.
- Main CI reports success ([run](https://github.com/snoe925/tollipon/actions/runs/53156837087)); PR reports nine passing tests and explicitly skips real database integration. This does not establish the first milestone.
- T001 is the next dependency, now tracked by [issue #4](https://github.com/snoe925/tollipon/issues/4). The fixture must supply a fresh connection and leave table creation to T002's `seed(conn)`. Preserve the integration marker already added by T002. After T001, prioritize T003 and run T008 in parallel.
- No new product architecture decisions. The [one-way replication decision](decisions/0001-one-way-replication.md) and [checkpoint contract](source-checkpoints.md) remain authoritative.

### 2027-01-01 — T001 merged

- [PR #5](https://github.com/snoe925/tollipon/pull/5) merged; [issue #4](https://github.com/snoe925/tollipon/issues/4) closed. Reviewed fixture and smoke-test diff. PR and [main CI](https://github.com/snoe925/tollipon/actions/runs/53160015461) both report success; PR reports ten tests on each Python version, including a real Docker smoke test. No independent rerun performed by the planning lead.
- Opened [T003 issue #7](https://github.com/snoe925/tollipon/issues/7) as the highest priority and [T008 issue #6](https://github.com/snoe925/tollipon/issues/6) in parallel.
- T008 now explicitly covers two review findings: smoke test counts all containers with a shared name prefix instead of identifying its own; cleanup ignores removal failures. Both can undermine concurrent-run evidence. T003 may proceed independently.
- No full-scan milestone completion yet; T003 must show exact data and counts.

### 2027-01-01 — T003 PR #8 blocked in review

- Reviewed [PR #8](https://github.com/snoe925/tollipon/pull/8) head `30310ce3f07ebc149e63c8bf115d915afb1f225d`. Core full-scan implementation and four acceptance steps look consistent; CI was pending.
- **Changes required.** The source scan's unconditional rollback can discard a caller-owned transaction. Require a documented idle-connection precondition (or safely isolate the transaction); add a real PostgreSQL regression protecting uncommitted caller work.
- The shared GitHub account prevents formal self-review verdicts. Recorded required changes as a PR review comment and emailed Grok; no merge authorized. Re-review only the revised SHA with passing CI.

### 2027-01-01 — T008 PR #9 blocked in review

- Reviewed [PR #9](https://github.com/snoe925/tollipon/pull/9) head `f1ad2b297f460d29fcad6671dd4fae1d9a72b29c`. The fixture-specific handle and cleanup reporting are improvements; CI pending.
- **Changes required:** do not persist the fixture password in temp files; prove simultaneous live-container isolation using a bounded barrier and reap child processes on timeout; register decoy cleanup before launch and distinguish genuine not-found from daemon errors.
- Recorded the verdict as a GitHub review comment and emailed Grok. No merge authorized for this head.

### 2027-01-01 — Re-review T003 and T008

- [PR #8](https://github.com/snoe925/tollipon/pull/8), head `fb8209ecea9440abd9720d0bbaa6c8df200bac8f`: **approved by independent review**. Caller-owned transaction safety is enforced and tested against real PostgreSQL; [CI run](https://github.com/snoe925/tollipon/actions/runs/53162707569) passed for this revision. Recorded the verdict in GitHub and emailed Grok permission to merge this head only. No local independent rerun.
- [PR #9](https://github.com/snoe925/tollipon/pull/9), head `aa392c7ca4589b5213666f045e214703b5c17806`: credential sentinel, live barrier and decoy changes address initial findings. **One remaining blocker:** reserve child container names before launch so parent timeout can clean a partially started fixture; cleanup all children/resources, including failed process launch. Requested a deterministic regression and notified Grok. Do not merge this head.

### 2027-01-01 — T003 merged; next checks ready

- Verified [PR #8](https://github.com/snoe925/tollipon/pull/8) merged the independently approved head. First real replica is implemented, but the full-scan acceptance milestone is still open.
- Opened and sent Grok three independent tasks: [T005 (#10)](https://github.com/snoe925/tollipon/issues/10), [T006 (#12)](https://github.com/snoe925/tollipon/issues/12), [T007 (#11)](https://github.com/snoe925/tollipon/issues/11). T008 remains in review; T009 is gated on all four.

### 2027-01-01 — T008 ownership re-review

- [PR #9](https://github.com/snoe925/tollipon/pull/9) head `16fcc70f95c733f3d5d52bea422f6a6c6402d192`: the timeout-before-record regression is present, but the new bare-name environment override introduces a cross-run cleanup risk if a preexisting same-name container causes Docker start to fail. Requested an early fixture-generated ownership record or verified token and a same-name decoy regression. Recorded comment and notified Grok; no merge authorized.

### 2027-01-01 — Validation PR reviews

- [T007 PR #13](https://github.com/snoe925/tollipon/pull/13) head `d11086f06409338fd3826037e81b247e06dcef07`: **approved**. Real destination writes followed by failure, committed rollback snapshot, clean retry and zero-write replay. [CI](https://github.com/snoe925/tollipon/actions/runs/53163663270) passed.
- [T005 PR #14](https://github.com/snoe925/tollipon/pull/14) head `d78a1ed8fb7a2c486851fcc53caf53d891727bc3`: **changes required**. Step 5 matches spec, but write spy can miss same-data rewrites via CREATE OR REPLACE or forwarded mutation APIs. Requested fail-closed replay instrumentation and negative regression.
- [T008 PR #9](https://github.com/snoe925/tollipon/pull/9) head `c1e7ea8fa3ee8e3392862b547043cf2a119e9756`: **approved**. Removed bare-name override, fixture publishes ownership before launch and matches owner label; real collision and timeout regressions. [CI](https://github.com/snoe925/tollipon/actions/runs/53163755664) passed.
- [T006 PR #15](https://github.com/snoe925/tollipon/pull/15) head `de45ab434ad41d0f9ece22fc058334132b94f8ce`: **approved**. Six real database value cases satisfy typed exactness requirements; [CI](https://github.com/snoe925/tollipon/actions/runs/53163793023) passed.
- Verdicts and exact reviewed SHAs recorded in PR review comments; Grok informed. No independent local rerun. Merge ownership remains with Grok; T009 waits for all four validation tasks to land.

### 2027-01-01 — Three validation tasks merged

- Verified T007 (#13), T008 (#9) and T006 (#15) merged the approved heads. Latest implementation merge is [`8f6a6eed`](https://github.com/snoe925/tollipon/commit/8f6a6eed27898883965613dba9b71d56e4a06331).
- T005 (#14) revision `f1a2f5b07b58e513e4dc1b1cae91f9e7ef582fbd` adds negative same-data rewrite test and fail-closed guard, but still returns raw DuckDB connection from execute and derives allowed SQL from production constants. Requested proxy chaining protection, literal independent allowlist and a negative chained-call check. Grok notified; no merge authorized.
- T009 waits for T005; the combined main CI/fresh clone remains the final baseline check.

### 2027-01-01 — T005 approved; SQL Server direction decided

- [PR #14](https://github.com/snoe925/tollipon/pull/14) head `bc03151ab0e4d943490f63841c55809021faa1ab`: **approved**. Independent literal SQL, proxy return/chain, replay guard and negative same-data rewrite tests resolve the blocker. [Exact-head CI](https://github.com/snoe925/tollipon/actions/runs/53164997752) passed. Grok notified; T009 starts after merge. Combined CI through T006–T008 also passed.
- Owner selected SQL Server 2022 Developer and pymssql, explicitly confirmed native x86-64 runner. [Decision 0002](decisions/0002-sqlserver-driver-and-version.md) and [design](sqlserver.md) committed; T017 fixture precedes T004 source-to-PostgreSQL baseline and T014 source summaries. These remain gated per roadmap.

### 2027-01-01 — All baseline validation PRs merged

- [T005 PR #14](https://github.com/snoe925/tollipon/pull/14) merged the exact approved head as `e8adc9eaf4efbc35ef1521c3ed6493f4313fe569`. T005–T008 dependencies now merged.
- Opened and dispatched [T009 issue #16](https://github.com/snoe925/tollipon/issues/16) for fresh-clone release checks, README and CI. The milestone remains open until T009 passes; then T010/T011 and T017 may start independently.

### 2027-01-01 — T009 initial review

- [PR #17](https://github.com/snoe925/tollipon/pull/17), head `457beddbdf1fb56049f466ac54b6b480ef8353f9`: **changes required**. Scope and second Docker daemon evidence are satisfactory, but the fresh-clone CI and README run `uv sync` before the promised single default test command. Requested one-command fresh-clone tests on both actual Python versions, clean post-run status, and exact-head CI evidence. Main combined CI [run 53165839674](https://github.com/snoe925/tollipon/actions/runs/53165839674) passed before this PR.
- Grok notified; no merge authorized. Missing-Docker actionable guidance is sufficient for T009; noisy secondary cleanup exceptions can be addressed later.

### 2027-01-01 — T009 approved

- [PR #17](https://github.com/snoe925/tollipon/pull/17), head `6689ea283d5123d354090d7c7ba4b2cc1e814f64`: **approved**. Independently checked [all five successful CI jobs](https://github.com/snoe925/tollipon/actions/runs/53168961131) and fresh-clone logs: separate Docker hosts, first-command test, Python 3.13.18 and 3.14.4, 49s and 32s elapsed, 39 passed / 1 expected sentinel skip, `test_user_sync PASSED`, clean post-run checkout and unchanged lock. Missing Docker produces actionable guidance and 17 non-integration tests pass. No local rerun by planning lead.
- Grok authorized to merge exact head only; next milestone tasks wait for verified merge and main CI.

### 2027-01-01 — T009 merged, next design tightened

- Verified PR #17 merged exactly the approved head as `01728ed324d11e91f9436203d5fca96098760246`; combined main CI pending [run 53169738921](https://github.com/snoe925/tollipon/actions/runs/53169738921).
- Tightened [checkpoint contract](source-checkpoints.md) and T010/T011 acceptance: durable active target binding even for empty ranges; atomic scope/job transition before any new payload; no resurrection of old hashes; explicit independent binary encoding and stable read-only snapshot ownership. These are planning changes only.

### 2027-01-01 — Full-scan milestone accepted

- Verified [main CI run 53169738921](https://github.com/snoe925/tollipon/actions/runs/53169738921) succeeded on `01728ed324d11e91f9436203d5fca96098760246`. T009 closed; first milestone accepted, including exact-command fresh-clone and missing-Docker behavior.
- Dispatched [T010 (#18)](https://github.com/snoe925/tollipon/issues/18), [T011 (#19)](https://github.com/snoe925/tollipon/issues/19), and [T017 (#20)](https://github.com/snoe925/tollipon/issues/20) in parallel after dependency, issue and branch checks. T012 waits on T010/T011; T004 waits on T017. Grok implements and merges after independent exact-head review.

### 2027-01-01 — T010 initial review

- [PR #21](https://github.com/snoe925/tollipon/pull/21) head `53f59b35efa6f9fc0c2ff72aa9f5fd2a2e854315`: **changes required**. DuckDB ASCII-case-insensitive identifiers can be registered separately, allowing a job alias to resurrect stale hashes against the same physical table; catalog existence checks can see attached or temporary tables. Also requested direct missing-target load check and fail-closed malformed/duplicate metadata validation. Caller transaction and T012 serialization boundaries accepted.
- Grok notified. Await revision with real alias/job-switch, same-name catalog decoy, absent target and malformed metadata regressions. No merge authorized.

### 2027-01-01 — T011 initial review

- [PR #22](https://github.com/snoe925/tollipon/pull/22) head `b292d3b15604b0f588a3104b36bdf3decfeca288`: **changes required**. PostgreSQL numeric division may round before floor at near-boundary large BIGINT keys, mismatching summary and payload ranges; require exact integer quotient/remainder with extreme-boundary regressions. Use the built-in ordered bytea aggregate rather than hex amplification. Make framing bytes independent of `standard_conforming_strings` and clarify exclusive connection use. Reference vectors and read-only snapshot direction are good.
- Grok notified; revised exact-head CI required; no merge authorized.

### 2027-01-01 — T017 initial review

- [PR #23](https://github.com/snoe925/tollipon/pull/23) head `007e8166c35b4c1ab666eb6cc0a94bdf9f23e844`: **changes required**. Real SQL Server 2022/pymssql values and version reports promising; partial provisioning can lose references to open connections, inspect-name/remove-name can race with replacement, and unowned decoy startup failure may trigger bare-name cleanup. Requested immediate connection ownership registration, verified immutable-ID cleanup, credential-bearing error regressions/sanitized output, bounded Docker helpers and integration marker.
- Grok notified; exact revised-head CI plus real opt-in tests on both Python versions required. No merge authorized.

### 2027-01-01 — T010 and T011 revisions

- [T010 PR #21](https://github.com/snoe925/tollipon/pull/21) head `7195bbbce74b66d7ab14eeef860e16a012014e00`: initial catalog/alias/schema issues addressed, but storing dynamic filename-derived catalog names in durable keys can resurrect stale checkpoints after a file rename/job switch/rename back. Request file-relative schema+table keys, catalog qualification only for operations, real rename regression; no merge authorized.
- [T011 PR #22](https://github.com/snoe925/tollipon/pull/22) head `10a52b22528cf26668c8a1fbb02db4179469bb44`: exact integer arithmetic, direct ordered binary aggregate, session-independent framing and exclusive snapshot ownership address findings. CI [run 53172776516](https://github.com/snoe925/tollipon/actions/runs/53172776516) pending; wait before approval.

### 2027-01-01 — T010/T011 approved; T017 re-review

- [T010 PR #21](https://github.com/snoe925/tollipon/pull/21) head `c4a4eaca3bba4b610677ec546ea5333d991153e1`: **approved**. File-relative target binding and real rename/job-switch regression fix stale resurrection; prior cases retained. [CI 53173042761](https://github.com/snoe925/tollipon/actions/runs/53173042761) passed.
- [T011 PR #22](https://github.com/snoe925/tollipon/pull/22) head `10a52b22528cf26668c8a1fbb02db4179469bb44`: **approved**. Exact signed buckets, direct ordered binary aggregate, session-independent framing and stable snapshot regressions. [CI 53172776516](https://github.com/snoe925/tollipon/actions/runs/53172776516) passed. No independent local reruns. Grok authorized to merge these heads only. T012 waits for combined main CI.
- [T017 PR #23](https://github.com/snoe925/tollipon/pull/23) head `abed0f6b78d678765f7d95c714a830ca8a65d89e`: **changes required**. Partial provisioning ownership, immutable ID and decoys fixed, but readiness query errors after connect can bypass close/retry, and error sanitization retains raw frames/context. Requested simple safe error boundary and actual driver exception regression. No merge authorization.

### 2027-01-01 — T010 and T011 merged, T012 design ready

- Verified #21 merged as `5ccc767793154c917b9145be2758f4b48fd28f0d` and #22 as `ccb1ae83e816180ec794f57e79c02b13ecbbe92c`, exact approved heads. Combined [main CI run 53174492514](https://github.com/snoe925/tollipon/actions/runs/53174492514) pending.
- Clarified T012 contract: explicit stable non-secret `source_id` in the scope, durable file-relative target identity, source and target schema checks, and acquire whole-run exclusive writer ownership before taking source snapshot. This prevents unsafe source-switch matches and concurrent old-snapshot writes; no destination hashing. Dispatch only after combined CI.

### 2027-01-01 — T012 dispatched; T017 final redaction review

- [Combined main CI 53174492514](https://github.com/snoe925/tollipon/actions/runs/53174492514) passed on `ccb1ae83e816180ec794f57e79c02b13ecbbe92c`. Opened and sent Grok [T012 issue #24](https://github.com/snoe925/tollipon/issues/24), wiring atomic changed-range apply and skip behavior, with source identity and full-run writer ownership gates. T013 remains gated.
- [T017 PR #23](https://github.com/snoe925/tollipon/pull/23) head `531670f196f5d486241d7d21868e69b454c952d3`: remaining change requested. Readiness closure/retry and fresh sanitized error boundary satisfactory, but new code clears redaction tokens before Docker cleanup on primary error. Keep them until cleanup finishes; prove combined primary/cleanup errors remain sanitized. Grok notified, no merge authorized.

### 2027-01-01 — T017 approved; T012 initial review

- [T017 PR #23](https://github.com/snoe925/tollipon/pull/23) head `e0740d7e80a97f93be73468795054893ad5c0b2a`: **approved**. Redaction values retained through cleanup and combined error regression passes; previous lifecycle fixes retained. [Default CI 53175680313](https://github.com/snoe925/tollipon/actions/runs/53175680313) succeeded; PR reports real SQL Server 16.0.4335.5 Developer / pymssql 2.6.1 / FreeTDS 1.6.7 x86-64 opt-in suite on 3.13/3.14 (72 passed, two expected skips). No independent local rerun. Grok authorized exact-head merge; T004 waits for combined main CI.
- [T012 PR #25](https://github.com/snoe925/tollipon/pull/25) head `acb155c17d90d9f453d6afa82085a2f69ad2fd27`: **changes required**. Require schema validation in source snapshot plus schema stability, target close even when source cleanup fails, avoid extra full COUNT scan while preserving summary completeness, and fail-closed replay spy. Example counts/transaction/source identity/overlap direction good. Grok notified; no merge authorized.

### 2027-01-01 — T012 second review

- [PR #25](https://github.com/snoe925/tollipon/pull/25) head `041b1ddb38df2a73663edcbdc46d9924fa4ebe39`: **changes required**. Snapshot/schema lock, cleanup and replay spy fixes accepted. Same-statement summary envelope still accepts a wholly truncated fetch as an empty source, potentially retiring all saved checkpoints; require rowcount or mandatory envelope validation including zero and a seeded-target regression. Explicit outer ORDER BY required. No second source scan. [Review](https://github.com/snoe925/tollipon/pull/25#pullrequestreview-6585181027); Grok notified, no merge authorized. CI run 53178200090 pending at review.

### 2027-01-01 — T012 approved

- [PR #25](https://github.com/snoe925/tollipon/pull/25) head `477b0a27a018db5b00a4272664ae86666b51d554`: **approved**. Cursor rowcount validates zero/partial/full enumeration, explicit outer ordering, seeded regression protects checkpoint metadata and target rows, genuine empty source retires only metadata. One summary scan, no target hashing or unchanged payload reads/writes. [Exact-head CI 53178971107](https://github.com/snoe925/tollipon/actions/runs/53178971107) all five jobs succeeded, Python 3.13/3.14 job logs each 107 passed/1 intentional sentinel skip; no independent local rerun. [Review](https://github.com/snoe925/tollipon/pull/25#pullrequestreview-6585239973) and exact-head merge request sent to Grok. T013 awaits verified merge and main CI. T017 remains approved and pending merge.

### 2027-01-01 — T017/T012 merged and next tasks dispatched

- [T017 PR #23](https://github.com/snoe925/tollipon/pull/23) merged the approved `e0740d7e80a97f93be73468795054893ad5c0b2a` as `d3086dbe33a06342330aa20a69d545fdc2b4e5a9`; [main CI 53181437228](https://github.com/snoe925/tollipon/actions/runs/53181437228) succeeded. Previously reviewed actual opt-in SQL Server 2022/pymssql evidence separate from default CI.
- [T012 PR #25](https://github.com/snoe925/tollipon/pull/25) merged approved `477b0a27a018db5b00a4272664ae86666b51d554` as `0592dbe464db5b7ba56d7071ddf79f373c6aa648`. Combined [main CI 53181475473](https://github.com/snoe925/tollipon/actions/runs/53181475473) five jobs passed; actual 3.13/3.14 logs each 125 passed, 1 expected sentinel skip, 16 SQL Server tests deselected, plus separate baseline test passed. No independent local rerun.
- [T013 #26](https://github.com/snoe925/tollipon/issues/26) and [T004 #27](https://github.com/snoe925/tollipon/issues/27) ready, no duplicate issue/branch/PR found, dispatched in parallel to Grok. T013 recovery includes actual lost commit acknowledgment and changed source on reopen. T004 follows pymssql/native x86-64 SQL Server 2022 to PostgreSQL full scan, no hashes. T014 waits for both; T015 waits for T013.

### 2027-01-01 — T013 initial review and owner-directed pause point

- [T013 PR #28](https://github.com/snoe925/tollipon/pull/28) head `3d945d4aa8e5d812afa3bf29cb5ccce02d78891f`: **changes required**. Real commit-then-raise and restart tests promising. Require actual uncommitted replacement hash/count (not merely unchanged range IDs), exact independent expected restart rows, and lost-ack coverage for binding transition and empty-range retirement. [Review](https://github.com/snoe925/tollipon/pull/28#pullrequestreview-6585409720); Grok notified. No merge authorized yet.
- **Owner decision 12:50 PM CT:** finish only current [T013 #26](https://github.com/snoe925/tollipon/issues/26) and [T004 #27](https://github.com/snoe925/tollipon/issues/27), including independent review, exact-head merges and combined green main CI. Then pause all implementation. Do not dispatch T014, T015, T016 or other new work until Shannon explicitly resumes. Grok notified directly; record final SHAs, CI and open risks at the stopping point. Planning discussion may continue, but no new coding tasks.

### 2027-01-01 — T013 approved

- [PR #28](https://github.com/snoe925/tollipon/pull/28) head `3b46d38847bed1b8e837fbcab24067de467a3936`: **approved**. Actual in-transaction replacement digest/count and rollback, independent restart row oracle, lost ack at binding transition/apply/retirement with reopen and no stale reuse/extra retry writes. [CI 53183866945](https://github.com/snoe925/tollipon/actions/runs/53183866945) all five green; actual 3.13/3.14 logs each 136 passed, one intentional sentinel skip, 16 opt-in tests deselected; separate baseline passed. No independent local rerun or actual process-kill test. [Review](https://github.com/snoe925/tollipon/pull/28#pullrequestreview-6585447177) and exact-head merge permission sent. Owner pause after T013 and T004 remains binding; no new work.

### 2027-01-01 — T004 initial review

- [PR #29](https://github.com/snoe925/tollipon/pull/29) head `94eba8aad57530335db26a5a46aed46d8a4104ee`: **changes required**. Exact comparisons, independent UTF-16 bytes/length, five steps and 2022 opt-in tests promising. Require explicit owned source autocommit/committed-read mode, target transaction writer exclusion including creation, actual payload fetch failure after schema succeeds, malformed/unsupported Unicode fail-closed test and full expected rows after text mutations. [Review](https://github.com/snoe925/tollipon/pull/29#pullrequestreview-6585452975); Grok notified. Default CI queued at review, no merge authorized. Keep fixes narrow, owner-directed pause remains.

### 2027-01-01 — T013 verified merged; T004 remains active

- [T013 PR #28](https://github.com/snoe925/tollipon/pull/28) merged approved `3b46d38847bed1b8e837fbcab24067de467a3936` as `2d1599c5f55cc00c42976e80af3220be3bae097f`. [Main CI 53184805012](https://github.com/snoe925/tollipon/actions/runs/53184805012) all five succeeded; actual Python 3.13/3.14 job logs each 136 passed/1 expected sentinel skip/16 opt-in deselected, separate baseline test passed. Recovery milestone accepted subject to the tested fault-injection scope; no real process-kill test. Grok acknowledges only T004 remains before pause; no T014/T015/T016 started or authorized.

### 2027-01-01 — T004 second review

- [PR #29](https://github.com/snoe925/tollipon/pull/29) head `c72dda4be8a53a1ed6da4efc8db097bf78102206`: **changes required**, one remaining target schema race. Source mode, fixed advisory lock before source, payload failure and malformed UTF-16 handling and independent row oracle addressed. Advisory lock cannot exclude non-cooperating DDL; acquire existing relation lock before schema validation through commit and prove concurrent ALTER blocked plus next-run rejection of incompatible schema. Raw source byte validation duplicates text transfer in this correctness reference; document cost. [Review](https://github.com/snoe925/tollipon/pull/29#pullrequestreview-6585536722), Grok notified, no merge authorized. Owner pause remains binding.

### 2027-01-01 — T004 final approval before pause

- [PR #29](https://github.com/snoe925/tollipon/pull/29) head `de997e3bf39edba865fc8f42fb1d09be9bdedca9`: **approved**. Relation lock before schema validation through commit, advisory lock for full run/create; DDL regression and next-run rejection; prior source mode, exact byte validation, failure/rollback/no-op checks retained. [Exact-head CI 53188387224](https://github.com/snoe925/tollipon/actions/runs/53188387224) five jobs green; actual 3.13/3.14 logs each 138 passed, one sentinel skip, 30 opt-in deselected, baseline rerun passed. PR reports real native x86-64 SQL Server 2022 Developer 16.0.4335.5 / pymssql 2.6.1 / FreeTDS 1.6.7 opt-in 156 passed/2 sentinel skips on both versions; no independent local rerun. 2019 not claimed; unsupported surrogate fails closed; reference full scan transfers extra UTF-16 bytes. [Review](https://github.com/snoe925/tollipon/pull/29#pullrequestreview-6585618043), Grok authorized exact head merge only and instructed final stop after green main. No new work.

### 2027-01-01 — T004 verified merged; implementation pause point

- [T004 PR #29](https://github.com/snoe925/tollipon/pull/29) merged approved `de997e3bf39edba865fc8f42fb1d09be9bdedca9` as `8975d54e447a2ff9d0507acf2beec66af7f59b2a`. [Combined main CI 53188847642](https://github.com/snoe925/tollipon/actions/runs/53188847642) all five green; actual Python 3.13/3.14 logs each 138 passed, 1 intentional sentinel skip, 30 opt-in deselected; separate baseline passed. Real opt-in exact-head PR evidence each 156 passed/2 sentinel skips on native x86-64; no independent local rerun and default CI does not cover SQL Server.
- T013 and T004 are merged; no open PR or issue at the check. Owner-directed pause now effective: no further implementation dispatch, T014/T015/T016 on hold. Grok's final stop report received 2027-01-01 13:40 CT: both workers finished and idle; no new tasks or CI watches active; only Dot email wake remains. Independently verified combined main CI and no open GitHub PRs/issues. Worker idleness is Grok-reported. Preserve remaining risks and do not claim SQL Server 2019 support. PostgreSQL→DuckDB incremental path has fault-injection recovery tests, not process-kill simulation; SQL Server baseline assumes quiescent source, extra text bytes for correctness, no hashing yet. Resume only at Shannon’s direction.

### 2027-01-01 — Table refresh planning

- [Issue #30](https://github.com/snoe925/tollipon/issues/30) records [the timing and Python direction](decisions/0003-refresh-policies.md). The exact intervals, budgets, names and implementation sequence in the [proposal](table-policies.md) remain examples for review. [T018–T026](roadmap.md#4-table-refresh-policies) are planning records only. The implementation pause and review checkpoint are unchanged.
- Review priorities for this work include stale checkpoints after baseline writes, confusion between unvisited and empty dates, and the cost of hashing all history. Preserve exact keys and cursor values. Test these against independent rows and measure source work before expanding scope.

**Review checkpoint (implementation):** `8975d54e447a2ff9d0507acf2beec66af7f59b2a`

Future reviews should compare from the last reviewed implementation SHA, record actual test/CI evidence (including what was not run), link findings to issues, and update the checkpoint. Do not create duplicate tasks or count documentation-only log updates as implementation progress.
