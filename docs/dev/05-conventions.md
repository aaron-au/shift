# 05 — Conventions & Dev Workflow

## The gate (ADR-0006)

`make check` is THE gate — identical locally, in the pre-push hook, and in
CI. In order it runs: `fmt-check` (gofmt/goimports drift), `tidy-check`
(`go mod tidy` per module, then fail on any `go.mod`/`go.sum` diff — on a clean
CI checkout the mutation is discarded, locally the diff **is** the fix),
`go vet`, golangci-lint (staticcheck, errcheck, **gosec**, noctx, errorlint,
rowserrcheck, bodyclose…), `actionlint` (GitHub Actions workflow YAML/expr +
shellcheck over `run:` scripts, fail-closed), `govulncheck` (reachability-based
CVE scan), gitleaks, `go test -race` across every module, and the per-package
coverage gate. Rules:

- Findings are **fixed or suppressed inline** with
  `//nolint:<linter> // reason`. Blanket config exclusions need an ADR.
- **Issue counts are uncapped.** golangci-lint's defaults truncate at 50 per
  linter and 3 per identical message, silently. The gate still fails, but the
  list you fix from would be a lie, and a sweep "finishes" with findings left
  behind. `issues.max-issues-per-linter: 0`, `max-same-issues: 0`.

### The enum gate: `exhaustive`

`exhaustive` fails a `switch` over a named enum type that does not name every
member — and deliberately **counts a `default:` clause as non-exhaustive**
(`default-signifies-exhaustive: false`). That setting is the whole point. The
defect it exists to catch is: an enum grows a member, and a switch with a
`default:` keeps compiling while silently handling the new member as whatever
the default assumed. ADR-0051 added `record.Kind` members
(decimal/timestamp/date/time); turning `default-signifies-exhaustive` on drops
the finding count by about three quarters and hides exactly that class. It
found a live one — see §"Temporal kinds are string kinds to a schema" in
[02-engine.md](02-engine.md).

The cost is that a genuinely total `default` has to say so:

```go
//exhaustive:ignore
// The arms are every SCALAR kind; the default is the containers, which have
// no CSV cell at all — the error names the fix.
switch v.Kind() {
```

The directive must be `//exhaustive:ignore` **on its own line** (no leading
space, no trailing prose on that line), with the reason on the lines under it.
Write the reason as a claim about totality — "the default is X, and X is
correct" — not "noisy linter". If you cannot state why the default is total,
that is the finding.

Prefer naming the case over ignoring it where the arm is genuinely reachable:
`task.Store.Update` names `StateWaiting` with a comment rather than leaving a
`default:`, so adding a `State` fails the switch instead of silently leaking a
gauge.

The rest of the correctness set, and what each is actually for: `depguard`
(the module-boundary build gate — see "Repo mechanics" below), `errchkjson`
(an unchecked `Encode` to a `ResponseWriter` puts a truncated body on the wire
and says nothing — excluded in tests, where the value is a literal), `musttag`,
`canonicalheader`, `protogetter`, `sloglint`, `mirror`/`unconvert`/`perfsprint`
(alloc round-trips, ADR-0003's thesis), `prealloc` (same thesis; excluded in
tests, where allocation is irrelevant), `gocritic`, `nilerr`, `nilnesserr`,
`recvcheck`, `errname`, `makezero`, `wastedassign`, `fatcontext`,
`durationcheck`, `loggercheck`, `reassign`, `asasalint`, `bidichk`, `iface`,
`gocheckcompilerdirectives`, `sqlclosecheck`, `usestdlibvars`, `misspell`,
`copyloopvar`, and the two test-hygiene ones, `thelper` (helpers must call
`t.Helper()`) and `tparallel`. `.golangci.yml` is the authority; if a linter
is enabled there and missing here, the list is what is wrong.

Three linters are deliberately **not** enabled. `unparam`'s findings here are
almost all test helpers that legitimately take a constant argument today.
`containedctx` flags the durability seams where a stored context is the design
(ADR-0002). `contextcheck` flags the same seams from the other side — task
execution must outlive the lease request that carried it (ADR-0002,
at-least-once), and cleanup and reporting use fresh bounded timeouts on
purpose; `noctx` already covers the real v0 lesson, which was context on HTTP
and DB calls.
- `-race` is never optional, and `check` runs **both** `make test` and
  `make cover`. That is deliberate, not duplication (TC-015, ADR-0022
  amendment 2026-08-09): `cover` sets `SHIFT_COVERAGE=1`, which **skips** the
  connector-subprocess and hub/e2e tests to keep the coverage number
  deterministic — and those are precisely the tests that prove crash recovery,
  exactly-once scheduling, the signed-artifact supply chain,
  secrets-never-at-rest and payload-never-to-hub. Dropping `test` here would
  make the gate fast by not running the proofs of the doctrine, so do not
  "optimise" it away. `make test` also runs `-shuffle=on -count=1`: shuffle
  surfaces order-dependent tests, and `-count=1` defeats the test cache, since
  a gate must never trust a stale pass.
- Benchmarks (`make bench`) are a separate, currently non-blocking CI job that
  *does* hard-enforce RSS bounds (`shift-bench -max-rss`) and transport parity
  (`-max-ratio`). `make bench-report` renders the visible scenario table.
- When govulncheck flags a reachable stdlib CVE, bump `toolchain` in
  `go.work` (this has already happened once: 1.26.2 → 1.26.5).
- One-time per clone: `make setup` (enables the pre-push hook).

## Repo mechanics

- **Workspace:** every top-level component is its own Go module listed in
  `go.work`; cross-module deps use `replace ../x` so modules also build
  standalone. New module ⇒ add to `go.work` **and** `MODULES` in the
  Makefile (that's what the gate iterates).
- **Dependency direction** (a build gate, not a review convention):
  `connectors → sdk → engine`; `engine` is stdlib-only, forever. `depguard`
  turns it into lint — seven path-scoped rule sets in `.golangci.yml`, so a
  forbidden import fails `make lint` rather than waiting for a reviewer to
  notice. The rules that carry the doctrine: `engine` and `pkg` are leaves,
  `hub` and `runner` never import `sdk` or the engine's payload plane
  (`stream`/`spill`/`mem`/`format`), and `gateway` imports none of them,
  because what a DMZ box can import is a security property (ADR-0038 §3).
  Adding any dep to engine, or any new dep tree elsewhere, deserves an ADR
  sentence at minimum.

  One trap if you edit those rules: `depguard` matches **absolute** paths, and
  CI checks out under `/home/runner/work/…`, so a `**/runner/**` glob matches
  every file in the repo. The runner rule is scoped to
  `runner/{internal,cmd}` for that reason.
- **Generated code** (`sdk/connectorpb`) is committed; regenerate with
  `make proto` (protoc + protoc-gen-go/go-grpc required locally).
- **Binaries** build to `bin/` (gitignored). `make build` covers `runnerd`,
  `hubd`, every `shift-connector-*`, `shift-consign`, `shift-bootstrap` and
  `shift-boomi-analyze`. Two are **not** in it: `gatewayd`, which `make
  images` builds straight into its OCI image and never into `bin/`, and
  `shift-bench`, which `make bench` builds into `bin/` as its first step.
  Build either directly if you want it on its own.

## Decision & documentation discipline

- Architectural decisions → `docs/adr/NNNN-slug.md` (Status, Context,
  Decision, Consequences). Changing a locked decision = a **superseding**
  ADR that references the old one. v0 died partly from silent forks; we
  don't do those.
- Every milestone updates: `PLAN.md` (exit criteria → measured result),
  `docs/bench-M*.md` if performance claims changed, the relevant
  `docs/dev/*` page, and `CLAUDE.md` if contracts/layout changed.
- Deliberate scope cuts are written down where they'll be found (PLAN
  "Deferred", or a GitHub issue) — silent truncation reads as "done".

## Coverage gate (ADR-0022)

- `make cover` (`scripts/coverage.sh`) runs race-enabled tests with
  `-coverpkg=./...` per module, correctly count-merges the profiles, and
  aggregates **per-package** statement coverage. `check` depends on it.
- **Hard per-package gate.** Floors live in `coverage.thresholds`
  (per-package override, else `default`); any gated package below its floor
  fails the build. **Excluded** (measured, not gated): `cmd/*`, `*/telemetry`,
  generated `connectorpb`, and test helpers (`pgtest`/`oidctest`/`sdktest`/
  `leaktest`/`e2e`). The exclusion regex lives in `scripts/coverage.sh`.
- **Ratchet:** after adding tests, `make cover-bump` rewrites the thresholds to
  achieved-minus-2pp (floors only ever rise); review + commit the diff.
- Artifacts land in `coverage/` (gitignored): `coverage.html` (browsable),
  `coverage.md` (the CI job-summary table), `coverage.json` (feeds the README
  badge via `scripts/badge.py` → `badges/coverage.json`).
- `-coverpkg=./...` matters: it counts coverage a package gets from *other*
  packages' tests (e.g. `runner/internal/task` is exercised largely through
  `service`/`e2e`), so the number reflects real integrated coverage, not just
  in-package tests.

## Testing idioms used here

> The idioms are below; **[`10-testing.md`](10-testing.md) is the guide to using
> them well** — non-vacuity, choosing the instrument, bounding units, and the
> checklist of what to sweep next. A test that has never been observed failing
> is not evidence.

- Differential testing against a reference implementation where one exists
  (ndjson vs `encoding/json`), plus `go test -fuzz` seeds kept green.
- Spilled-vs-in-memory equivalence for anything with an overflow path.
- Error-path tests are first-class: auth rejection, version mismatch,
  corrupt/truncated input, injected action failures (see
  `sdk/sdktest/protocol_test.go`).
- Integration tests that spawn real subprocesses guard with
  `testing.Short()` and build what they need into `t.TempDir()`.
- `testing.AllocsPerRun` locks in zero-alloc claims (`record` tests).
- **Batch-lifetime checking** for any reader or operator — wrap the input in
  `engine/batchtest` and the contract enforces itself:

  ```go
  batchtest.AssertPoisonSafe(t, func() batchtest.Source {
      return NewReader(strings.NewReader(in), ReaderOptions{BatchRecords: 4})
  })
  // downstream code (operators, pipelines): AssertPoisonSafeChain(t, newInput, build)
  ```

  It drives the same input twice — once normally, once with each batch's memory
  destroyed at the instant its lifetime ends — and fails on any difference. A
  reader or operator that keeps a slice into a batch it already handed on shows
  up as a diff; one that copies what it keeps is untouched.

  Two things to know before you use it:

  - It **fatals if fewer than two batches retired.** A one-batch test invalidates
    nothing while anything is still looking, so it would pass while proving
    nothing. Feed more input or lower the reader's batch size.
  - Use the `Unordered` variant only where output order genuinely carries no
    meaning (the aggregate emits groups in hash order). Everywhere else the
    ordered comparison is strictly stronger.

  Rationale and findings: `docs/assurance/test-conformance.md` (TC-009).

- **Goroutine-leak checking** in any package that starts goroutines — add
  `func TestMain(m *testing.M) { leaktest.Main(m) }` (`engine/leaktest`; the
  gateway imports its own copy at `gateway/internal/leaktest`, since
  `gateway/go.mod` must stay dependency-free). Wired today in `engine/stream`,
  `sdk/host`, `runner/internal/{service,gwclient,connpool,api,leaseloop}`,
  `hub/internal/scheduler`, `gateway/internal/{ingress,runners}`.

  The check diffs goroutine identities across the run, so pre-existing
  framework goroutines are ignored and nothing needs tuning per package. Two
  consequences worth knowing before you debug a failure:

  - **A test that constructs a `Service`, `Pool` or client must close it.**
    Most leaks it reports are a missing `t.Cleanup(func(){ x.Close() })`, not a
    product bug — but it found a real one on its first run (`sdk/host.connect`
    stranding a gRPC `ClientConn`), which is the point.
  - **Unclosed `net/http` and `database/sql` handles are NOT excused.** They
    are deliberately absent from the ignore list; an idle connection surviving
    the suite means something was left open.

  Rationale and findings: `docs/assurance/test-conformance.md` (TC-001).

## Style notes that keep recurring

- Wrap errors with `%w` and operator/action context; compare with
  `errors.Is` (errorlint enforces).
- Reused scratch: `fmt.Appendf(buf[:0], ...)`, builders, batches — the
  allocation discipline is cultural, not just in the engine.
- Panics are for programmer errors only (builder misuse); data errors are
  errors.
- Ports/paths/limits are flags or config with sane defaults — no
  hardcoded magic (another v0 lesson; see `_archive`).

## Customer designs never enter this repository

`pkg/boomi` analyzes Boomi exports, which are customer integration designs:
folder hierarchies, endpoint names, author email addresses, business logic. The
analyzer therefore takes an export **path** and is run against designs wherever
they are allowed to live — it never needs a copy inside the repo, and one must
never be committed.

Everything under `pkg/boomi/testdata/` is hand-authored to mirror the *shape*
of a real export with invented content. If a future fixture needs a construct
we have only seen in a customer file, re-create it synthetically rather than
copying it.
