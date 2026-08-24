# Stream C: assurance and placement

Branch: `test/register-debt-and-placement` off main after Phase 0. Touches `hub/internal/store`, `hub/e2e`, `docs/assurance`, format packages (with coordination, see hotspots in `00-sprint.md`).

Hard exclusions for this stream: `engine/format/ndjson/*` (Stream A owns it, including the TC-022 ndjson half), `engine/{spill,mem}` (A4 owns them).

## C1: doc drift sweep [S] [CORE]

Do first. Zero conflict, restores honest state after the 2026-08-23 register sweep.
Files and fixes:

- `docs/dev/10-testing.md` §12: TC-002 shows unchecked but closed 2026-08-09 (register line ~56 and prune note ~728); the RBAC line is closed by TC-044/045; TC-050 to TC-057 (ADR-0055 family) missing from the checklist entirely.
- `docs/assurance/test-conformance.md` line ~651: "Still todo, and only closable once the node is built" is stale, the verify node is built. What actually remains there is the studio authoring surface.
- TC-048/TC-049 numbering gap (sequence jumps TC-047 to TC-050): add a note recording the gap so README rule 4 (append-only, stable IDs) stays honest.
- `docs/security/threat-model.md` §3-4: ADR-0054, ADR-0055 and the allow_local conversion listed as in-progress but landed in Phase 0.
- Delete HANDOVER.md (it says to, once picked up) and the stale HANDOFF.md (lists M6d/M6e as next; both shipped 2026-07-21).

Exit: register and guides agree with code on main. No invariant claim changes without evidence.

## C2: TC-007b, migrations against a populated database [M] [CORE]

Land before C4, so migration 0027 arrives under the immutability regime.
Refs: register TC-007 row, hub half. `Store.Migrate` has only ever been applied to an empty database; 26 released migration files.
Files: new test in `hub/internal/store` using `pgtest`; `hub/internal/store/migrations/` read-only.

Work: seed a populated v(N-1) database (apply 0001 through the previous head, insert representative rows in every table), apply the head migration, assert data and constraints survive. Second half: a migration-file immutability check, recorded digests per released file, a changed file fails the test. That makes "migrations are production code" (ADR-0006) enforceable rather than aspirational.

Exit: TC-007 hub half closed in the register. Immutability check runs as part of the normal suite.

## C3: TC-035, e2e stability under load [S-M] [CORE]

Parallel with anything.
Refs: register TC-035 row. `TestCrashRecovery` and the idempotency-key redispatch test timed out once at 155s/103s against a 20-72s norm during full `make test`, then passed five straight. Both spawn real `runnerd` plus connectors while the rest of the suite parallelises against one Postgres.
Files: `hub/e2e/`, Makefile test targets.

Work: isolate the process-spawning e2e tests (serial package or a dedicated make target the full run invokes after the parallel bulk) and/or convert their waits to condition-based. Anti-goal, stated in the register and repeated here: no timeout inflation. A longer timeout hides the sensitivity, it does not remove it.

Exit: five consecutive clean full `make test` runs under normal parallel load. Register row closed.

## C4: ADR-0030 lease half, group-aware placement [L] [CORE]

The biggest C item. Depends on C2 (immutability regime first).
Refs: ADR-0030. The gateway-route selector half is built; the hub lease half is not. `Store.Claim` filters only `account_id` plus the test tier, so any runner in an account claims any task. The ADR already specifies the shape: `runners.groups text[] DEFAULT '{default}'` with a GIN index, `target_group` on the work.
Files: new migration `0027` (0026 is `0026_execution_intents.sql`, landed in Phase 0), `hub/internal/store/{queue.go,runners.go,flows.go}`, `hub/internal/api` (deploy-time validation), `runner/internal/{hubclient,leaseloop}` (declare groups at startup), `hub/e2e` placement test.

Work order: migration, then the group predicate in `Claim`, then runner group declaration, then deploy-time validation. Two diagnostics: "no runner in this group" named at deploy time, and a legible task-level diagnostic when a group empties after deploy (a task should say why it is not being claimed, not sit silently).

Exit: e2e proves a task targeted at group X is never leased by a runner outside X, including the race where a runner joins mid-claim. Empty-group deploy answers with the named diagnostic. Register rows appended, placement is a new invariant class.

## C5: TC-024, encoding hostility [M] [STRETCH]

Wait for A2 to merge, then coordinate: ndjson cases either land through Stream A's agent or after A is fully done in those files.
Refs: register TC-024. Invalid UTF-8, mixed encodings, BOMs, NUL bytes, lone surrogates. The invariant to pin: degrade visibly or refuse, never silent mojibake a downstream system trusts.
Files: `engine/format/{csvf,xmlf,edi,fixedw}` tests first, ndjson last; minimal production changes where current behavior is silent corruption.

Work: define the policy per reader (replacement character plus a flag, or refusal), then assert what a customer receives for each hostile input. Errors stay payload-free (`engine/payloadtest`).

Exit: TC-024 closed with received-behavior assertions per format.

## C6: TC-022 residual, xmlf half [S] [STRETCH]

The ndjson half moved to A2. Give `engine/format/xmlf` an explicit width bound (element/attribute count per record) instead of the indirect per-segment cap.

Exit: width bounded as a stated property, a width-bomb test, register updated.

## C7: sweep tests, two picks [S each] [STRETCH]

From the `docs/dev/10-testing.md` §12 unchecked list. Recommended picks, chosen to avoid Stream A's files:

- DST cron single-fire: ADR-0012 scheduler, UTC crons, Postgres `now()` as the only clock. Does a schedule fire exactly once across a DST boundary?
- Idempotency under contention: two runners racing the same key. TC-010 covers stable-across-redispatch; the concurrent race is the open half.

Not these, while A4 is open: spill exhaustion attribution, governor `Used()` drift (both live in A4's files).

Exit: each pick lands as a test plus a register row plus a checklist tick in §12.

## Within-stream order

C1, then C2, then C4 (migrations serialize). C3 parallel any time. C5/C6/C7 after their coordination points.
