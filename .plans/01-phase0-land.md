# Phase 0: land the unpushed security stack

Sequential. Blocks all three streams. Budget: 1-2 days.

## Why this is first

Roughly seven commits of security work exist only on this machine: fixes for one Critical finding (OIDC default-admin) and three High findings from the 2026-08-23 external Codex review. The assurance register and threat model already describe these fixes in the past tense, so the docs disagree with anything a reader sees on `main`. Nothing is backed up on the remote.

State at planning time:

- PR #105 open: branch `docs/testing-lessons`, commit `e5039c5`, docs only (`docs/dev/10-testing.md`).
- Branch `fix/payload-and-authority-boundaries`, unpushed, 4 commits stacked on `e5039c5`:
  - `22539db` fix(security): hub was storing payload; connectors could read runner secrets (TC-036/037)
  - `99ac584` fix(connectors): four connectors, five silent defects (TC-038/039/040)
  - `f8526ca` feat(verify): ADR-0053 `@verify` node (TC-025/026)
- ~205 uncommitted paths on top (ADR-0054, ADR-0055, egress caps, and more; see P0.3).

## P0.1 Merge PR #105

Docs only. Merge it. Exit: `e5039c5` content on main.

## P0.2 Land the branch

Fetch, rebase `fix/payload-and-authority-boundaries` onto main. The rebase drops the duplicated `e5039c5`. Stash or hold the uncommitted tree first (`git stash --include-untracked` or commit P0.3 slices onto the branch before rebasing, executor's call, but do not lose the working tree). Push, open PR, merge. Each of the three commits already passed `make check` per HANDOVER.md, but re-verify after rebase: `golangci-lint cache clean && make check`.

Exit: `22539db`, `99ac584`, `f8526ca` content on main.

## P0.3 Slice the uncommitted tree into three commits

Order matters. Each commit must be green under `golangci-lint cache clean && make check` on its own.

**Commit 1, ADR-0054 hub authorization.** The Critical remediation. `docs/adr/0054-hub-authorization.md`, `hub/internal/perm/`, `hub/internal/store/grants.go`, `hub/internal/api/grants.go`, migration `0024_authorization.sql`, oidcauth changes, route/middleware edits, register rows TC-044/045.

**Commit 2, ADR-0055 task-scoped secret grants.** `docs/adr/0055-task-scoped-secret-capability.md`, `hub/internal/{store,api}/taskgrants*`, migration `0025_task_grants.sql`, `runner/internal/{hubclient,bind,leaseloop,task}` changes, register rows TC-050 to TC-057.

**Commit 3, egress capability plus hardening plus docs.** `sdk/egress.go` and `sdk/host/env*`, every `egresscap_test.go` / `localegress_test.go` across the connectors (TC-046/047), `runner/cmd/runnerd/listen.go` off-loopback fail-closed plus its test (TC-042), `runner/internal/api/bodylimit_test.go` (TC-043), `scripts/check-action-pins.sh` plus workflow edits, `SECURITY.md`, `docs/security/threat-model.md`, README rewrite, CLAUDE.md and PLAN.md updates.

Judgment call, recorded here so nobody re-litigates it: if a slice cannot pass `make check` alone (register rows referencing tests in a later slice, shared file edits), merge slices 2 and 3 rather than reorder tests. Landing beats commit aesthetics.

`codex_review.txtar` is untracked review input, not product code. Do not commit it. Leave it on disk or move it out of the repo.

## P0.4 Push, PR, merge

Exit for Phase 0 as a whole:

- `git status` clean (HANDOVER.md deletion is Stream C's C1, leave it).
- Main green in CI.
- All remediation content from P0.2 and P0.3 on main.
- Every stream branches off this main.
