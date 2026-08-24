# Test conformance register (living document)

**Question this answers:** for every property an accepted ADR asserts, is there
a test that would **fail** if the property regressed?

Not "is there a test near that code", and not "is the package above its coverage
floor" — those are `docs/test-plan.md` and `coverage.thresholds`. This register
tracks the narrower, harsher thing: *the invariant is enforced, not merely
stated.* A package can sit at 95% coverage while the one contract whose
violation would sink the product is held up by a comment.

See [`README.md`](README.md) for the rules. The load-bearing one:

> **A row is ✅ only when it names a test that fails if the invariant breaks.**
> "Code review", "convention", "depguard covers it" ⇒ ⬜ or 🟡, never ✅.

**Status legend:** ⬜ todo · 🟡 partial (something tests it, but not the claim) ·
✅ done (test named) · ➖ deliberately not tested (reason recorded in §4)

---

## 1. Sweep log

| # | Date | Commit | Scope | Method |
|---|---|---|---|---|
| 1 | 2026-08-09 | `4e908b5` | All 7 modules vs every ADR marked accepted/built | Enumerated 1519 `func Test*`, 5 fuzz targets, 7 bench files, 5 e2e scenarios; cross-read against the 40 built ADRs; checked `Makefile`/`ci.yml`/`coverage.thresholds` for what actually gates. Findings TC-001…TC-016. |
| 2 | 2026-08-12 | (this branch) | All 7 modules, via the static gate rather than the test surface | Enabled 21 correctness linters (`exhaustive`, `errchkjson`, `musttag`, `canonicalheader`, `sloglint`, `mirror`, `recvcheck`… — see `docs/dev/05-conventions.md`) and uncapped issue counts, then triaged every finding. Method note: **a linter is a sweep instrument.** It reads what the tests cannot — the switch that compiles and is wrong. `exhaustive` alone surfaced 47 switches; 45 were genuinely total and now say so, one was TC-041, one was `leaseloop` comparing `task.State` against string literals. Findings TC-041. |
| 3 | 2026-08-24 | (this branch) | Documentation against code, rather than code against the ADRs | A reconciliation, not a sweep, and it is here because rule 5 says every pass gets logged. Every status claim in this register, in `docs/dev/10-testing.md` §12, in `docs/security/threat-model.md` and in `README.md` was read against the code on `main` after ADR-0053, ADR-0054 and ADR-0055 landed. Most of the drift flattered nothing and simply lagged. One ran the other way and mattered: the threat model was still telling operators that a runner credential resolves every secret in the account, after ADR-0055 had made that false. The pass also turned up a gap nobody had written down, that `flows:write` plus `exec:run` reaches any secret in the account by enqueueing an explicitly-versioned draft, which is now a row in the threat model's gap table. No register row moved and no test changed. |

**Open / closed:** see the status column. Rows TC-017/TC-018 were opened by the
sweep that closed TC-003 — a register that never grows is a register nobody is
using.

**Repeating a sweep.** Dump the surface first, then read it against the ADR list
rather than reading packages one at a time — the gaps are absences, and absences
only show up against a claim:

```sh
grep -rhn "^func Test" --include='*_test.go' . | grep -v _archive \
  | sed 's/^[0-9]*:func //;s/(.*//' | sort > /tmp/tests.txt
grep -rn "^func Fuzz\|^func Benchmark" --include='*_test.go' . | grep -v _archive
for f in docs/adr/0*.md; do printf "%-52s %s\n" "$(basename "$f")" "$(grep -m1 -i '^Status:' "$f")"; done
```

Then for each **built** ADR, ask: which line in `/tmp/tests.txt` fails if this
ADR's central claim stops being true? No line ⇒ a row below.

---

## 2. Register

### 2a. Missing test *types* — whole categories absent

| ID | Claim / ADR | Evidence today | Gap | Status |
|---|---|---|---|---|
| TC-001 | Every task gets its own goroutine(s); branches run concurrently and terminate (ADR-0005, ADR-0029) | `engine/leaktest` (+ its verbatim gateway copy), wired as `TestMain` in 10 packages — see the closure note below | **Closed 2026-08-09.** Found and fixed one production leak (`sdk/host.connect` stranding a gRPC `ClientConn`) and three test-hygiene leaks | ✅ |
| TC-002 | Alert on metric names; they are an operator contract (ADR-0020) | Three layers. `hub/internal/telemetry/conformance_test.go` and `runner/internal/telemetry/conformance_test.go` build the real handler, collect once and parse the exposition — `TestTheHubScrapeExposesExactlyThePinnedMetrics` and `TestTheRunnerScrapeExposesExactlyThePinnedMetrics` assert the surface EQUALS the pinned set, alongside `*MetricTypesAreStable`, `*MetricLabelsArePinned` and `TestNo{Hub,Runner}MetricCarriesAnUnboundedLabel`. `pkg/shiftlog/metrics_conformance_test.go` covers what no single module can see: `TestOnlyTheKnownComponentsRegisterMetrics` (a third component that starts exporting), `TestMetricNamesFollowTheConvention` (over source literals, because an OTel observable nothing observes emits nothing to scrape), `TestNoMetricLabelIsHighCardinality` and `TestTheCardinalityDenylistHasNotDrifted` | **Closed 2026-08-09** and recorded here on 2026-08-23; the row was stale, not the work. The gap was real when written — a metric rename does not break a build, it silently stops matching, and an alert meant to page somebody never fires again. Two decisions are worth keeping: the scrape tests are the authority on names because a source scan cannot prove what is actually exported, and `shift_flow_stops_total` is the one metric outside its component's prefix (a `@stop` is a property of the flow, ADR-0031 §3) — listed as an exception so it stays a decision rather than a precedent | ✅ |
| TC-003 | Parsers eating untrusted bytes never panic/hang/over-allocate (ADR-0022 §5, ADR-0042) | 8 new targets across `edi`, `fixedw`, `xmlf`, `csvf`, `record` (ParsePath + scalars), `schema` (Compile + Validate), wired into `make fuzz` | **Closed 2026-08-09. Found a real memory-exhaustion bug in `edi` — fixed.** Gateway ingress and starlark script text remain unfuzzed (⇒ TC-017) | ✅ |
| TC-004 | Exact decimal/temporal semantics: 128-bit `Compare`, `ExactSum` (ADR-0051) | `engine/record/{decimal_diff_test.go,temporal_diff_test.go}` — generated inputs checked against `math/big` and `time`, plus 3 fuzz targets | **Closed 2026-08-09.** No bug — but 3 of 5 injected mutants were caught ONLY by these tests, which is the hand-picked-cases weakness demonstrated rather than asserted | ✅ |
| TC-005 | **Any** validated topology executes — nested fan-out, mixed fan-out/fan-in included (ADR-0029) | `runner/internal/service/topology_gen_test.go` — 32 generated valid DAGs from a fixed seed at 12,000 records, asserting exact record conservation | **Closed 2026-08-09; the claim was FALSE and is now true.** Five real executor bugs found (TC-027, TC-028, TC-033, TC-034, TC-029) and all five fixed. The last suppression — a 9-record corpus, kept only so the enrichment shape failed instead of hanging — was lifted on 2026-08-10 with TC-029 | ✅ |
| TC-006 | 0-alloc steady state on the hot path (ADR-0003, ADR-0004) | `alloc_test.go` in `engine/{stream,record,format/ndjson,format/csvf}` — every hot path measured, 0 asserted exactly where it is 0 | **Closed 2026-08-09.** Found and **fixed** three per-record allocations on hot paths (coerce-to-text, JSONReader, csvf typed columns); corrected an inaccurate package doc | ✅ |
| TC-007 | Protocol + artifact versioning stays backward-compatible (ADR-0007, ADR-0047); migrations are production code (ADR-0006) | `sdk/host/legacy_connector_test.go` — a real protocol-1 connector subprocess driven through the current Launch/handshake/Pull path | 🟡 **Connector half closed 2026-08-09.** The hub-schema half is still open: `Store.Migrate` is only ever applied to an EMPTY database — no populated v(N−1) upgrade, no immutability check on released migration files | 🟡 |
| TC-008 | Store-failure error arms behave (ADR-0009, ADR-0049) | `hub/internal/api/{faultinject_test.go,storefault_test.go}` — faults injected at the DATABASE (row triggers raising a chosen SQLSTATE on a chosen firing), so real transactions really roll back | **Closed 2026-08-09.** No partial-write bug found: every multi-statement operation rolled back cleanly. api coverage 87.3% → 89.7%, so the apologetic 87 floor can go back to 88 | ✅ |

**TC-001 closure note (2026-08-09).**

*What was built.* `engine/leaktest` — a stdlib-only detector (~250 lines of
`runtime.Stack` parsing). Not `go.uber.org/goleak`: `engine/go.mod` and
`gateway/go.mod` both have zero `require` lines, and for the gateway that is
enforced by `TestGatewayModuleStaysDependencyFree` — a security property, since
the gateway is the one component in a DMZ. The gateway therefore holds a
**verbatim copy** under `gateway/internal/leaktest`, the same arrangement
ADR-0046 §2 uses for logging, held byte-identical from the package clause down
by `TestTheGatewayLeaktestCopyHasNotDrifted` in `pkg/shiftlog`.

The check is a goroutine-**identity diff** (alive at the end, not alive at the
start), not a stack denylist, so pre-existing framework goroutines never
register and no per-package tuning is needed. Runtime-owned creators (GC
workers, signal goroutines) are ignored; `net/http` persistConn loops and
`database/sql` connection openers deliberately are **not** — an unclosed client
is a finding, not noise.

*Wired into* (`TestMain`): `engine/stream`, `sdk/host`, `runner/internal/`
`{service,gwclient,connpool,api,leaseloop}`, `hub/internal/scheduler`,
`gateway/internal/{ingress,runners}`. Excluded from the coverage gate
(`scripts/coverage.sh` `EXCLUDE_RE`) as a test helper, per ADR-0022.

*Findings, all fixed:*

| Kind | Where | What |
|---|---|---|
| **Production** | `sdk/host.connect` | The gRPC `ClientConn` was closed only on the handshake-timeout arm. The connector-exited and context-cancelled arms returned with it open, and both callers (`Launch`, `Attach`) discard the `Process` on error — so nothing downstream could ever close it. A runner whose connector kept dying leaked a connection and its goroutines **per relaunch attempt**, for the life of the process (ADR-0005). Now closed once, in a `defer`, on every failure path. Regression test: `TestAFailedConnectDoesNotStrandTheConnection` — verified to fail (4 and 5 stranded goroutines) with the fix reverted |
| Test hygiene | `runner/internal/gwclient` | `service.New` starts a connpool reaper; two construction sites never closed it (one a helper shared by 3 tests) |
| Test hygiene | `sdk/host.serveRaw` | A test proving Attach *refuses* still left a live gRPC server behind. Cleanup now stops it the way a host would |

*Also improved:* the report tallies leaks by creator frame **before** the capped
stacks — with 5 of 40 stacks printed, the counts were the only place the shape
of the leak survived.

*Not yet wired:* the `connectors/*` packages and `hub/internal/api`. Neither is
goroutine-centric, so they were left for a later pass rather than done thinly.

**TC-003 closure note (2026-08-09) — real bug found in `engine/format/edi`.**

`MaxSegmentBytes` was bypassed on the EDIFACT release-character path.
`readSegment` appended the escape pair and `continue`d, skipping the size check
every other byte passed through — so an interchange of `?a?a?a…` with no
segment terminator buffered **the entire file**, whatever the limit said. `?`
is the *default* EDIFACT release character, so no unusual UNA header is needed:
a trading partner sending a 1 GB file of escape pairs put 1 GB in the runner.

That is simultaneously the failure `DefaultMaxSegmentBytes`' own doc comment
says it exists to prevent ("reading it to EOF would buffer the whole file — the
one thing this package exists not to do"), the streaming doctrine's central
rule, and TC-003's stated property. It is reachable from untrusted partner
input with no authentication.

The fuzzer found it in **five seconds**, via the bound assertion rather than a
crash — which is why the targets assert declared limits and not merely "did not
panic". Fixed by restructuring the loop as a `switch` with ONE bound check on
every path that grows the buffer, so a future branch cannot reintroduce the
bypass by forgetting to fall through. Regression test:
`TestAnEndlessRunOfEscapesIsBoundedLikeAnyOtherSegment`, verified to fail
without the fix. The fixed reader then survived 14M executions.

Targets assert real bounds, not just absence of panic: `edi` MaxSegmentBytes,
`xmlf` MaxDepth (re-measured per record), `fixedw`/`csvf` batch and field
counts, `ParsePath` compiled steps ≤ input bytes, `schema` MaxViolations and
`Valid`/`Validate` agreement.

**Also reported, not a fuzz finding:** `schema.Compile` inlines each `$ref` by
recompiling its target per reference site, and its cycle guard only covers the
current stack — so a diamond of `$defs` compiles in 2^n nodes from ~1 KB of
schema. Only reachable by an authenticated flow author today. Logged as TC-018.

**TC-014 closure note (2026-08-09).** The package had no tests at all; its 86%
came entirely from `service`/`api` exercising it in passing, which evaporates
the moment a caller changes. Four defects surfaced:

- **Fixed — in-flight gauge leak.** `Waiting`/`Running` are gauges; `Submitted`/
  `Completed`/`Failed` are lifetime counters. Eviction deleted a *non-terminal*
  task without retiring its gauge, and the later `Update` that would have
  decremented finds no record and returns. On a long-lived runner the counts
  only ever climb — a dashboard reading "37 running" on an idle box.
- **Fixed — terminal tasks could be re-terminated,** counting in both
  `Completed` and `Failed`. Both are monotonic, so the double count is
  permanent. `service.run`'s panic guard was the *only* thing preventing it;
  it is now a second line of defence. The outcome is immutable; other fields
  (a late error string, a capture) stay writable.
- **Recorded, not fixed — `Get`/`Recent` return shallow copies.** A caller can
  write through `Ops`, `Captured` or `Checkpoint` into the stored task with no
  lock held. No current caller does; latent rather than live.
- **Recorded, not fixed — a duplicate id would nil-deref `Recent`.**
  Unreachable while ids are 16 random bytes, but an unguarded invariant.

**TC-010 closure note (2026-08-09).** Tested at **both** levels, and the reason
is the finding: four deliberate breaks were injected, and the fourth — the
runner's `leaseloop` appending `:retry` to the key on attempt 2 — **passed
every store-level test** and was caught only by the e2e. The store proves the
column survives; only an end-to-end run proves what the *sink* receives.

The e2e observes the `Idempotency-Key` headers a real HTTP destination actually
received across a SIGKILL redispatch, and asserts attempt 2's key is byte-
identical to attempt 1's. The store tests cover the lease-expiry path, the
separate `Fail`-and-requeue path (different SQL, so separately breakable), and
that a keyless task stays keyless. **No bug found: the key is stable.**

One nuance worth knowing: a task with no idempotency key is *not* keyless at
the sink — the runner substitutes the task id, which is equally stable. "No key"
at the API means "task-id-keyed" at the sink.

### 2d. Opened by a later sweep

Rows raised while closing an earlier one. Numbered from where §2a left off.

**TC-048 and TC-049 were never issued.** The sequence jumps from TC-047 to
TC-050, and no row has ever carried either id (`git log -S TC-048 -- docs/`
returns nothing). Recorded because [`README.md`](README.md) rule 4 makes ids
stable and rows append-only, so a gap otherwise reads as two rows somebody
deleted. Do not reuse them: an id that once meant nothing is cheaper than an id
that meant two different things.

| ID | Claim / ADR | Evidence today | Gap | Status |
|---|---|---|---|---|
| TC-017 | The remaining untrusted-input surfaces are fuzzed (ADR-0022 §5) | 6 new targets in `make fuzz`: `gateway/internal/ingress` (whole request line, identity forwarding, status-path split, X-Forwarded-For) and `runner/internal/starlarkop` (Compile, Run) | **Closed 2026-08-10.** ~21M executions, **no production bug** — and three defects in the *tests*, which is the finding. See the closure note | ✅ |
| TC-018 | Schema compilation is bounded (ADR-0042) | `engine/schema/expansion_test.go` — a 40-level `$defs` diamond, plus guards for ordinary reuse and for indirect recursion | **Closed 2026-08-10.** Measured: **3,694 bytes of schema text had not finished compiling after 20 seconds** (2^40 nodes). `$ref` targets are now memoised — compiled once, node shared — which is sound because a compiled node is immutable and compilation is context-free. Now 0.00s and 0 MiB. The recursion guard is unaffected: the memo is written only AFTER a successful compile, so a target still on the stack can never be served from it (pinned by its own test) | ✅ |
| TC-038 | **A side-effecting connector honours at-least-once** (ADR-0002, ADR-0009) | `amqpconn/ack_test.go` (a torn-down, an incomplete and a broken run each leave every message unacknowledged; a clean one acknowledges all of them) and `smtpconn/idempotency_test.go` (two attempts of the same task deliver identical Message-IDs, and two different messages still differ) | **Closed 2026-08-11; the claim was FALSE in two connectors.** `amqp consume` acknowledged each message as its record entered the batch, so a sink failure, a task timeout or a killed runner DELETED messages that were never delivered anywhere — at-most-once, silently, on a platform whose contract is at-least-once. `smtp send` generated a random Message-ID per send, so a re-dispatched attempt was indistinguishable from new mail to every system and person downstream. Both fixed; see the closure note | ✅ |
| TC-039 | **A credential is not sent over a transport that discloses it** (ADR-0006 "encrypted by default") | `dbconn/sslmode_test.go` (the assembled DSN carries `sslmode=require`, an explicit mode is honoured, a caller's own DSN is untouched); `soapconn/authtransport_test.go` (basic auth to `http://` is refused at Open, allowed with `allow_insecure_auth`, and unauthenticated plaintext is untouched) | **Closed 2026-08-11.** The db connector defaulted to libpq's `prefer`, which asks for TLS and CONTINUES IN CLEARTEXT when the server declines — no error, no warning, the password on the wire. The soap connector sent Basic credentials to any endpoint including `http://`, where the password is readable by every hop and is the same on every call. Neither had a signal an operator could have noticed | ✅ |
| TC-040 | **Config cannot redirect a connector to a host of the author's choosing** (ADR-0027, issue #5) | `azureblobconn/account_test.go` — nine hostile account names (path escape, userinfo, subdomain, port, scheme, trailing space, and Azure's own length/case rules) refused; ordinary names and the other auth modes untouched | **Closed 2026-08-11.** `serviceURL` built `https://<account>.blob.core.windows.net/` by substitution with the account unvalidated, so an account of `acct@attacker.example` or `evil.example.com/x` chose the host. The network guard cannot see it: it inspects the address that comes out of the URL, where a redirected request looks exactly like an intended one. Checking against Azure's own naming rule refuses nothing Azure would issue | ✅ |
| TC-037 | **A connector's authority is bounded by what it is given, not by who signed it** (ADR-0001, ADR-0011) | `sdk/host/env_test.go` — the runner's real credential variable names are put in the parent environment and asserted absent from the child by NAME and by VALUE; plus the allowlist's own hole (`SHIFT_CONNECTOR_ENV_ALLOW`) is asserted unable to re-open a `SHIFT_` name | **Closed 2026-08-11; the claim was FALSE.** `Launch` spawned with `os.Environ()`, so every connector — including a third-party one an operator installed this morning — could read `SHIFT_HUB_CRED_FILE`, `SHIFT_HUB_KEK_FILE`, `SHIFT_HUB_ADMIN_TOKEN`, `SHIFT_HUB_OIDC_CLIENT_SECRET` and, in the single-box "just runs" bundle, `SHIFT_HUB_DB`. Now three tiers cross and nothing else. Non-vacuity: the change broke seven `sdk/host` tests that were re-exec'ing themselves through an inherited variable — they now pass it through `LaunchOptions.Env`, which is the production shape | ✅ |
| TC-036 | **The hub holds no payload after a run FAILS** (ADR-0016) | `hub/e2e/TestAFailedRunLeaksNoPayloadIntoTheHub` — two real failing runs (a malformed record, a 422 from the origin) against a real hub, then the TC-013 sweep over every row of every table, the API and both logs; plus `engine/payloadtest` (harness + engine-wide sweep) and `connectors/internal/httpconn/payloadleak_test.go` | **Closed 2026-08-11; the claim was FALSE.** TC-013 proved hub-blindness for a run that SUCCEEDS. The failure path is the one an error message is *required* to cross, and the engine quoted the value it rejected at 20 sites (`coerce`, `csvf`, `fixedw`, `ndjson`, `edi`, `record.Parse*`), as did three connector error paths (http source/sink status bodies, soap fault reason). The leak is durable: `tasks.error` / `direct_executions.error` outlive the run. See the closure note | ✅ |
| TC-042 | **The runner's control surface is never both reachable and unauthenticated** (ADR-0016, ADR-0038) | `runner/cmd/runnerd/listen_test.go` — `TestControlAuthErr` over 14 address spellings × {users, no users}: the loopback forms must start with no credentials, every wildcard/name/routable form must refuse, and the refusal must name both remedies | **Closed 2026-08-23; the claim was FALSE.** An off-loopback bind with no `SHIFT_RUNNER_USERS` logged `runner.control.unauthenticated` and **served anyway** — a surface that executes supplied flows, registers webhooks, starts benchmarks and reads ADR-0014 capture samples. The reachability test was `strings.HasPrefix(listen, "127.0.0.1:")`, so it also mis-classified the two spellings that matter most: `0.0.0.0:8340` and `:8340` were "non-loopback" only by luck of the prefix, and `127.5.5.5`/`[::1]` were called exposed. Now a startup refusal, and `deploy/compose.yml` — which set `0.0.0.0:8340` with no users, exposing the runner to every container on the network — carries a dev credential | ✅ |
| TC-043 | **An oversized inbound body is refused, never truncated and executed** (ADR-0016) | `runner/internal/api/bodylimit_test.go` — `TestWebhookOversizedBodyIsRefusedAndSubmitsNoTask` asserts on the **task store** (one byte over the cap ⇒ 413 and no task), with an in-limit control submission first so the "no task" assertion cannot be vacuous; `TestWebhookRegistrationOversizedDocumentIs413` covers the registration half | **Closed 2026-08-23; the claim was FALSE.** `io.ReadAll(io.LimitReader(r.Body, maxWebhookBody))` returns the first `maxWebhookBody` bytes with a **nil error**, so an over-limit request was indistinguishable from an at-limit one: the truncated prefix was submitted as the whole payload, 202 returned, nothing logged. Half a record executed and nothing downstream could tell. Now `http.MaxBytesReader` + 413. Non-vacuity: reverting the one line fails both the store assertion (2 tasks) and the status assertion (202) | ✅ |
| TC-044 | **An identity the IdP verifies is not thereby authorized** (ADR-0054, ADR-0009) | `hub/internal/api/oidc_secrets_test.go` — `TestUngrantedIdentityGetsNothing` (a valid token with no grant is refused on four routes **and leaves no user row**), `TestGrantPrecedence` (subject → email → group; most privileged wins within the group kind), `TestUnverifiedEmailMatchesNoGrant`, `TestPermissionsAreEnforcedPerRoute` (15 role × route cases, mostly negative); `hub/internal/perm/perm_test.go` for the vocabulary itself | **Closed 2026-08-23; the claim was FALSE.** `users.role` was declared `DEFAULT 'admin'` and `UpsertUserByOIDC` JIT-provisioned on first sight of a verified token, so any identity a broadly-scoped IdP would accept administered the whole control plane — secrets, publisher keys, artifacts, runners, gateways, routes, schedules. There was also no route that could demote anyone: `SetUserRole` existed and nothing called it. Now membership is `identity_grants` and routes require one permission each. Non-vacuity: the "no user row" assertion is what fails if the refusal is added but provisioning is left in — the shape the naive fix takes | ✅ |
| TC-045 | **A permission cannot be added without landing in a role** (ADR-0054) | `hub/internal/perm/perm_test.go` — `TestViewerIsExactlyTheReads` asserts the viewer set EQUALS every `P` ending in `:read`; `TestAdminHoldsEverything`; `TestEveryPermissionIsReachable` (every permission is held by some non-admin role, or is named in an explicit admin-only list); `TestUnknownRoleCarriesNothing` | **Closed 2026-08-23.** Opened with TC-044 rather than found by it: a permission vocabulary drifts silently, and the failure mode is a viewer who cannot see something, which nobody reports as a security bug. The convention test earned itself immediately — `audit:read` was defined as a read permission and withheld from `viewer`, the single exception that would have made the rule uncheckable. Resolved by granting it, not by exempting it | ✅ |
| TC-041 | **A `verify` step judges a record by what it IS, not by which reader produced it** (ADR-0053, ADR-0051) | `engine/schema/temporal_test.go` — `TestATemporalRecordGetsTheSameVerdictAsItsJSONRendering` sweeps 11 schemas × 3 temporal kinds and asserts the native value and the same record round-tripped through the REAL ndjson writer/reader get identical verdicts; plus the canonical-text assertions and the allocation bound | **Closed 2026-08-12; the claim was FALSE.** `typeSet.matches` had no arm for `KindTimestamp`/`KindDate`/`KindTime`, so they fell to `default: return false`. JSON has no temporal type, so a schema written against the wire form says `{"type":"string"}` — meaning a CSV or fixed-width feed with a date column sent **100% of its records to the invalid arm**, while the identical data routed through NDJSON passed. Nothing in the data or the schema would have explained it. Found by enabling `exhaustive`, not by a test; the pre-existing test asserted the OPPOSITE and had to be reversed (its reasoning was true before ADR-0053 moved this package onto the payload path) | ✅ |
| TC-046 | **A flow document cannot grant itself the runner's internal network** (ADR-0016 two planes, ADR-0015, issue #5) | `connectors/localegress_test.go` — `TestADocumentCannotGrantItselfInternalNetworkAccess` opens every one of the 10 connectors that publish `allow_local` through its PUBLIC action surface and requires a refusal naming `SHIFT_ALLOW_LOCAL_EGRESS`; `TestTheDeploymentGrantIsWhatMakesAllowLocalWork` is the other half (an unconditional refusal would pass the first and break every self-hosted deployment); `TestEveryConnectorWithAllowLocalIsListedHere` re-derives the set from the published schemas, so an eleventh connector cannot be added outside the sweep. Parsing: `sdk/egress_test.go` (only `1`/`true`, case-insensitive; empty, `0`, `yes`, `on` and garbage all fail closed). Delivery: `sdk/host/env_test.go` `TestTheLocalEgressCapabilityCrossesAndNothingElseDoesByPrefix` — the grant reaches the child, an unlisted `SHIFT_` name does not | **Closed 2026-08-23; the claim was FALSE.** Every network connector had a careful post-DNS guard against loopback, link-local (169.254.169.254), RFC1918/ULA and CGNAT — and an `allow_local` boolean in ordinary flow config that switched it off. Authoring a flow therefore carried the authority to reach the runner's loopback services, the pod network, the Kubernetes API and cloud metadata. ADR-0015's name-based policy could not help a deployment that legitimately needs the http connector. The privilege now sits where the trust boundary is: the document REQUESTS, the deployment GRANTS (`SHIFT_ALLOW_LOCAL_EGRESS`, `connectorOwned` allowlist, `sdk.RequireLocalEgress` at config-validation time so an operator learns at publish, not from a refused connection). Non-vacuity: the change broke ~65 existing connector tests that reached loopback test servers through `allow_local` alone — each now grants the capability the way an operator would | ✅ |
| TC-047 | **`allow_local` cannot relax transport VERIFICATION from the document alone** (ADR-0006 "encrypted by default", TC-039) | `sftpconn/localegress_test.go` `TestAnUnverifiedHostKeyNeedsTheDeploymentNotJustTheDocument` (full truth table over grant × request against `hostKeyCallback`, plus `TestAPinnedHostKeyIsHonouredWithoutAnyDeploymentGrant`); `ftpconn/localegress_test.go` `TestPlaintextCredentialsNeedTheDeploymentNotJustTheDocument` (same table over `validateConn`, plus `TestAnonymousPlaintextFTPStillNeedsNoCapability` so the rule is not read as "FTPS or nothing"); `smtpconn/localegress_test.go` `TestSendingWithoutSTARTTLSNeedsTheDeploymentNotJustTheDocument` (same table against `dial` on a real in-process server that advertises no STARTTLS — the branch is on a live connection, so a test of validation alone would say nothing) | **Closed 2026-08-23.** Three connectors overloaded one boolean with a second, larger privilege: `sftp` returned `ssh.InsecureIgnoreHostKey()`, `ftp` permitted credentials over a plaintext control connection, `smtp` permitted sending with no STARTTLS. Those are not "which hosts are reachable" — they decide whether the far end is who it claims and whether the payload and the password are readable in transit. Each is now gated on the same deployment capability at its POINT OF USE as well as in validation, deliberately redundant so the dangerous half does not rest on one call site staying in the right order. `ftp`'s `insecure_tls` is deliberately NOT covered: reachability is an operator's decision about a network, trusting an unverifiable certificate is a per-target decision that belongs in the flow document where a reviewer sees it (its own comment already made that argument) | ✅ |
| TC-050 | **A runner may decrypt only what the work it was handed references** (ADR-0055 §1/§2, ADR-0010) | `hub/internal/store/taskgrants_test.go` — `TestClaimIssuesAGrantCoveringTheTasksTransitiveReferences` (the lease carries a grant at all), `TestConsumeTaskGrantRefusesAnotherTasksReferences` (task A's live grant cannot fetch task B's names, and still works for A — so the refusal is about the names, not a broken grant), `TestConsumeTaskGrantRefusesAnUnreferencedName` (a real secret in the same account that this task does not reference); `hub/internal/api/taskgrants_test.go` `TestGrantedResolveReturnsTheFlowsOwnReferences` for the positive path over HTTP | **Closed 2026-08-23; the claim was FALSE.** `POST /api/v1/secrets/resolve` took a caller-supplied list of up to 100 names bound to the account and to nothing else — not to a task, not to a lease, not to the references in the work the hub had actually dispatched. A stolen runner credential, or one compromised connector subprocess, read every secret in the tenant in a handful of requests; the audit log recorded the extraction without bounding it. `store.Claim` now issues a grant in the SAME transaction as the lease, naming exactly the reachable set | ✅ |
| TC-051 | **A grant is not bearer-transferable between runners** (ADR-0055 §2) | `hub/internal/store/taskgrants_test.go` `TestConsumeTaskGrantRefusesTheWrongRunner` — a second registered runner presenting a valid, live, unconsumed grant is refused with the runner reason, **and** the owner's single use is asserted intact afterwards; `hub/internal/api/taskgrants_test.go` `TestAGrantIsRefusedForAnotherRunner` at the HTTP edge | **Closed 2026-08-23.** The second half is the load-bearing one: a check that refused the thief but SPENT the grant would convert an interception attempt into a denial of service on the legitimate task, and a test asserting only the 403 would call that a pass | ✅ |
| TC-052 | **A grant is single-use per attempt, and a re-dispatch gets a new one** (ADR-0055 §2) | `hub/internal/store/taskgrants_test.go` `TestConsumeTaskGrantRefusesASecondUse` and `TestARedispatchedAttemptGetsANewGrant` (a different grant id, and it works); `hub/internal/api/taskgrants_test.go` `TestGrantedResolveReturnsTheFlowsOwnReferences` asserts the replay 403 over HTTP; the runner side is held to one `bind.Apply` per attempt by `leaseloop.execute` | **Closed 2026-08-23.** Single use only means anything if retry still works — without the re-dispatch half, "refuse the second use" and "break every retried task" are the same test | ✅ |
| TC-053 | **A capability to decrypt dies with the lease that justified it** (ADR-0055 §2, ADR-0009 zombie-result rejection) | `hub/internal/store/taskgrants_test.go` `TestConsumeTaskGrantRefusesWhenTheLeaseIsNoLongerHeld` — subtest `requeued` fails the task back to the queue while the grant is still UNEXPIRED, so nothing but the live-lease check can refuse it, and asserts that exact reason; subtest `lease expired` covers the wall-clock case | **Closed 2026-08-23.** This is the property a signed capability could not have had (ADR-0055 §4) and the reason a row was chosen over an HMAC. A runner whose lease expired was already forbidden to report results; it is now equally forbidden to decrypt, so the two rules finally say the same thing | ✅ |
| TC-054 | **A valid runner credential alone resolves nothing** (ADR-0055 §2) | `hub/internal/api/taskgrants_test.go` `TestResolveRoutesRefuseWithoutAGrant` — all three resolve routes with a real registered runner and no header answer 403 `task_grant_required` naming the header, plus five malformed header shapes (`garbage`, `.`, `id.`, `.token`, whitespace); `hub/internal/store/taskgrants_test.go` `TestConsumeTaskGrantRefusesAnAbsentOrWrongToken` at the store layer, which also asserts that none of the refused attempts spent the real grant | **Closed 2026-08-23.** The absent-capability case is the one a permissive parser turns into "the caller declined to prove anything, so allow it". Table-driven over the three routes so a fourth resolve route cannot be added outside it | ✅ |
| TC-055 | **The authorized set is transitive through connections** (ADR-0055 §1, ADR-0034, ADR-0035 §3) | `hub/internal/store/taskgrants_test.go` `TestClaimIssuesAGrantCoveringTheTasksTransitiveReferences` (the grant contains the secret only the CONNECTION mentions); `hub/internal/api/taskgrants_test.go` `TestGrantedResolveReturnsTheFlowsOwnReferences` (the runner never names `sftp-pw` and could not, yet gets it); `runner/internal/bind/bind_test.go` `TestApplyResolvesSecretsInsideAConnection` for the substitution half | **Closed 2026-08-23.** Opened with TC-050 rather than found by it. A grant that stopped at `SecretRefs()` would have been a correct-looking capability that silently broke every flow using an ADR-0034 connection with a credential in it — and the failure would have surfaced as a connector authentication error, which is the last place anyone looks for an authorization bug | ✅ |
| TC-056 | ~~**A non-queue execution cannot name a secret no stored flow references**~~ — **SUPERSEDED by TC-058/TC-059 the same day** (ADR-0055 §3, ADR-0016) | The original evidence was `TestNonQueueGrantOnlyCoversWhatAStoredFlowReferences` and `TestFlowGrantScopeCoversAnyStoredVersionAndRefusesUnknownFlows`. **Both have been deleted**, the second because it asserted the vulnerability as expected success: it REQUIRED a grant covering references from a published v1 *and* a draft v2 | **Retracted 2026-08-23.** The invariant as written was too weak to be worth holding, and holding it read as safety. "No stored flow references this name" bounds which SECRETS a grant can cover; it says nothing about which FLOW a runner may name, and the flow name came from the runner. So a compromised credential could name any flow in the tenant, and because drafts counted, `flows:write` reached every runner's secrets. The lesson is the one this register exists for: an invariant that is true, tested, and about the wrong noun is worse than an open row, because nobody re-reads it | ❌ |
| TC-058 | **A runner cannot obtain a capability for a flow the hub never assigned it** (ADR-0055 §3, ADR-0016) | `hub/internal/store/taskgrants_test.go` `TestExecutionIntentRefusesAFlowTheRunnerWasNotAssigned` — a published, real flow with a real secret is refused because nothing exposes it; an unknown flow gets the SAME refusal (no enumeration oracle); an exposed-but-unpublished flow is refused; then the webhook is enabled and the identical request succeeds, so the refusals are about the assignment and not the runner, the account or the flow; finally the hook is disabled and it is refused again. `TestExecutionIntentHonoursGatewayRouteSelectors` covers the per-runner half: two runners, one route, one set of labels. `hub/internal/api/taskgrants_test.go` `TestARunnerCannotObtainAGrantForAFlowItWasNotAssigned` at the edge, which also asserts the secret's VALUE appears in no response body and that the runner's own assigned flow — referencing the same secret — still works | **Closed 2026-08-23; TC-056 was the weaker claim in its place.** Non-vacuity proven by reverting the assignment predicate to "the flow exists": both headline tests fail, naming the unassigned flow | ✅ |
| TC-059 | **A reference added to a DRAFT is not thereby obtainable by any runner** (ADR-0055 §3, ADR-0054) | `hub/internal/store/taskgrants_test.go` `TestAGrantFromAnIntentCoversOnlyThePublishedVersion` — v1 is published and exposed, an unpublished v2 reaches for a different secret AND a different connection, both are refused naming the version, and v1's own references (including the one only its connection carries) still resolve; `hub/internal/api/taskgrants_test.go` `TestADraftReferenceIsNotObtainableByAnyRunner` over HTTP, asserting the refusal carries no value | **Closed 2026-08-23.** This is the privilege escalation the retracted TC-056 permitted: a `developer` holds `flows:write`, which is enough to deploy a draft and write a connection, so under the union rule adding one `{"$secret":…}` to an unpublished version handed every runner in the tenant authority over it. ADR-0054 separated publish from write precisely so that deployment is the privileged act; this path was not honouring that | ✅ |
| TC-060 | **An execution intent is single-use, runner-bound, and cannot be re-declared** (ADR-0055 §3) | `hub/internal/store/taskgrants_test.go` `TestExecutionIntentIsSingleUseAndRunnerBound` — re-declaring an invocation id is a conflict; a second runner spending the intent is refused AND the owner's one use survives the attempt; the replay is refused; unknown and malformed ids are refused. `hub/internal/api/taskgrants_test.go` `TestExecutionIntentIsSingleUseAndRunnerBound` at the edge, plus the 422s for a declaration with no id and a grant request with no intent | **Closed 2026-08-23.** The "theft did not spend it" assertion is the load-bearing one, as it was for TC-051: a check that refuses the thief but consumes the intent turns an interception attempt into a denial of service on a live execution, and a test asserting only the 403 calls that a pass | ✅ |
| TC-061 | **An execution intent expires, and its grant cannot outlive it** (ADR-0055 §3) | `hub/internal/store/execution_intents_internal_test.go` `TestExecutionIntentExpires` — an internal test because the TTL is two minutes by construction and a test must not sleep for it; it back-dates `expires_at` on a row that is valid in every other respect (unconsumed, correctly owned, published, exposed) so nothing but the expiry can refuse it, and asserts that exact reason. A live intent is spent successfully first, so the refusal is not vacuous. `TestAnIntentsGrantExpiresWithTheIntent` pins the inheritance | **Closed 2026-08-23.** Reaching the row directly was chosen over widening `OpenExecutionIntent` with a TTL parameter: "how long may this authorization live" is not a caller's decision, and a seam that lets the runner-facing handler pick would be the next finding | ✅ |
| TC-062 | **A failed resolution leaves the grant UNSPENT and retryable under the same lease** (ADR-0055 §2) | `hub/internal/store/taskgrants_test.go` `TestAFailedResolveLeavesTheGrantUnspent` — the connection is genuinely deleted between issue and resolve (not mocked), the decrypt callback then fails on a second attempt, and the third attempt under the SAME grant succeeds and returns both the asked-for and the transitively folded name; the fourth is refused as consumed, so single use is intact rather than traded away. `hub/internal/api/connections_test.go` covers both real causes over HTTP: `TestResolveConnectionsIsRunnerRealm` (deleted connection, restored, retry ⇒ 200) and `TestResolveTaskConfigRejectsUnknownNames` (deleted secret, restored, retry ⇒ 200 with the new value) | **Closed 2026-08-23; the claim was FALSE.** `ConsumeTaskGrant` wrote `consumed_at` and COMMITTED, and only then did the handler load connections, fold in their references and decrypt. So an ordinary operational event — a connection deleted mid-flight, a KEK provider having a bad minute, a database blip — permanently spent the runner's one use on a request that returned nothing, and the task failed instead of retrying under a still-live lease. It failed closed, so it never widened access; it made a recoverable error unrecoverable, and the code comment claiming consumption happened after "every check" was simply wrong. Non-vacuity proven by moving the consume back before the work: the retry assertions fail with "already consumed" | ✅ |
| TC-063 | **A connection edited after issue cannot smuggle a secret past the grant** (ADR-0055 §2, ADR-0034) | `hub/internal/store/taskgrants_test.go` `TestAConnectionCannotSmuggleASecretPastTheGrant` — the connection is re-pointed at a different secret after the claim, and the fold refuses naming it, with the decrypt callback failing the test if it runs at all | **Closed 2026-08-23.** Connections are not versioned (ADR-0034 open question 3), so anyone who can write a connection can change what a live grant would transitively cover. The folded names were never in the request, so the request-level check cannot see them; they are checked separately, inside the same snapshot that verified the grant | ✅ |
| TC-030 | **A router-generated 404/405 carries the ADR-0023 envelope, like every other error** | `hub/internal/api/routererr_test.go` — the wrong method on a known path and an unknown path both answer in the envelope; `TestTheAllowHeaderSurvivesTheRewrite`; `TestAHandlersOwn404IsNotRewritten` and `TestASuccessfulResponseIsUntouched` bound the middleware so it cannot rewrite an answer a handler meant | **Closed 2026-08-10.** Opened as a "recorded, not fixed" finding of TC-012 and decided in favour of holding ADR-0023 as written rather than narrowing it to handler-generated errors. Reachable by ordinary client error, not only by probing — it was found by a test of ours requesting `/api/v1/runners/lease`. Non-vacuity: removing the middleware fails three tests | ✅ |
| TC-031 | **A hub whose database is down says so, rather than "unauthorized"** (ADR-0009) | `hub/internal/api/dbdown_test.go` — `TestARunnerIsToldTheHubIsUnavailableNotThatItIsUnauthorized` and `TestAGenuinelyBadCredentialIsStill401`, which is the half that keeps the fix from making the hub unable to say "not you" | **Closed 2026-08-10.** `authRunner` is a DB round-trip and any error became an opaque 401. The consequence was checked rather than assumed: `hubclient` does not treat 401 as terminal and `leaseloop` retries with backoff, so this was a **diagnosability** bug, not an availability one — the fleet recovered while telling the operator the wrong story, and a whole fleet reporting "unauthorized" at once looks like a credential problem. Only `store.ErrUnauthorized` is 401 now; anything else is 503. Non-vacuity: restoring the blanket 401 fails the outage test with the exact envelope | ✅ |
| TC-032 | **An object key cannot traverse when a normalising proxy sits in front of a custom endpoint** (TC-023) | `connectors/internal/s3conn/dotsegment_test.go` — `TestADotSegmentIsRefusedLoudlyWhenACustomEndpointIsConfigured`, plus `TestTheSameKeysAreAcceptedAgainstAWS` and `TestAKeyThatMerelyContainsDotsIsStillAccepted` so the rule cannot widen into refusing legal AWS keys | **Closed 2026-08-10.** Carried out of TC-023 as "reported, not fixed": `..` reached the request line unescaped (`/b/../../etc/passwd`). Real S3 treats keys opaquely, so the risk is entirely the reverse proxy in front of an S3-compatible endpoint, which resolves `..` by default — hence the rule is scoped to exactly that configuration. The refusal is loud and names both conditions; silently cleaning the key would read a DIFFERENT object and report success. **s3 0.5.0 → 0.6.0, `behaviour-change`** | ✅ |
| TC-057 | **A grant refusal is opaque to the caller and legible in the audit log — names only** (ADR-0055, ADR-0016, TC-036) | `hub/internal/api/taskgrants_test.go` `TestGrantRefusalsAreIndistinguishable` (a wrong token and an unknown grant produce byte-identical code+message) and `TestGrantIssueAndConsumeAreAudited` (`task_grant.issue`/`.consume`/`.denied` rows all present, and no audit `detail` contains the secret's VALUE); store-side, every `assertDenied` call asserts the specific internal reason, which is what keeps the opaque external answer from being the only thing anyone can see | **Closed 2026-08-23.** Two failure modes at once: distinguishing "wrong runner" from "already consumed" maps the table one request at a time, and an audit trail that recorded what it authorized rather than which NAMES it authorized would be a second copy of the secret store. The store's refusal reasons carry names and states only | ✅ |
| TC-065 | **A `shift-bench` figure measures the engine, not the harness feeding it** (ADR-0003 "honest metrics", ADR-0022) | `engine/cmd/shift-bench/main_test.go` `TestGeneratorMatchesFmt` — the hand-rolled generator is byte-identical to the original `fmt` format strings, kept in the test as the oracle, over 20,000 records per case across four group cardinalities and both formats. `TestProfilesAreWritten` holds the `-cpuprofile`/`-memprofile` flags to writing complete, gzip-intact profiles, since the attribution is only checkable if the profile is readable; `TestTheFirstRunReportsItsOwnCPUAndNotTheProcessHistory` burns 400 ms of CPU before measuring and fails if the first run is billed for it | **Closed 2026-08-24; the claim was FALSE.** The generator ran `fmt.Appendf` lazily inside `Read`, which the source calls inside the read stage's TIMED region. It was 22.25% of the CPU profile and **100%** of the reported allocations: the 7.36 allocs/record that `docs/bench-M1.md` credited to the streaming engine were the harness making up data. The corroboration is the `baseline` scenario losing exactly the same 7.4. The two halves of this row are separable and both needed — the oracle keeps the WORKLOAD fixed while its cost changes, so a later "improvement" cannot be the generator quietly emitting easier data; the profile check keeps the evidence readable. Non-vacuity: reverting `appendRecord` to a near-miss (dropping the `%06d` pad) fails the oracle at record 0 | ✅ |

| TC-064 | **The gateway's control-listener shared secret is a loopback affordance, and setting it off-loopback stops the process** (ADR-0038 §6a as superseded, ADR-0049) | `gateway/cmd/gatewayd/main_test.go` `TestControlSecretIsALoopbackAffordance` — a token on `127.0.0.1`/`localhost` is honoured; on `:8444`, `0.0.0.0:8444` and `10.0.0.5:8444` `controlSecret` returns an error and no token; the same gate applies to `SHIFT_GATEWAY_CONTROL_TOKEN_FILE`, which is how compose and k8s hand the secret over; and the refusal is asserted not to quote the token | **Closed 2026-08-24.** Opened by the B5 deletion. The token used to be read unconditionally and passed to `NewDispatch`, so off-loopback it was an extra bearer check layered on mTLS — harmless in itself, and a second answer to "what authenticates this port" for a credential that cannot tell a runner the gateway is real. Refusing beats ignoring: a silently dropped token leaves an operator believing the port is authenticated, and every log line agrees with them. Non-vacuity: returning the token unconditionally fails the three off-loopback spellings and the file case | ✅ |

**TC-012 closure note.** The 401 is the response a client meets more often than
any other, and it was the one shape no client could parse the same way as the
rest. Now routed through `writeErr` like everything else; the MESSAGE stays
deliberately uninformative (one opaque failure per path, no oracle) — shape and
detail are separate decisions. Verified: the tightened sweep fails against the
old code with *"Content-Type = text/plain … body is not the ADR-0023 envelope"*.

Enumeration is the part worth copying: the stdlib mux does not expose its
patterns, so the sweep parses `api.go` with `go/ast` and asserts the swept set
EQUALS the registered set. Adding a route without adding a case fails the test —
which is the only version of this sweep that keeps working.

Three further findings from TC-008/TC-012, recorded not fixed:

- ~~**405 Method Not Allowed is router-generated `text/plain`**~~ — **FIXED
  2026-08-10 (TC-030).** Decided in favour of holding ADR-0023's promise as
  written rather than narrowing it: `routerErrors` middleware rewrites a
  ROUTER-generated 404/405 into the envelope, distinguished from a handler's own
  answer by the content type writeJSON has already set. The mux's `Allow` header
  survives, since it is the useful part of a 405. Reachable by ordinary client
  error, not only by probing — it was found by a test of ours that requested
  `/api/v1/runners/lease` instead of `/api/v1/lease`. Non-vacuity: removing the
  middleware fails three tests (`hub/internal/api/routererr_test.go`).
- ~~**A runner gets 401 when the hub's DATABASE is down**~~ — **FIXED
  2026-08-10 (TC-031).** `authRunner` is a DB round-trip and any error became an
  opaque 401. Checked the consequence rather than assuming it: `hubclient` does
  **not** treat 401 as terminal, and `leaseloop` retries with backoff, so this
  was a **diagnosability** bug, not an availability one — the fleet recovered
  while telling the operator the wrong story, and every runner reporting
  "unauthorized" at once looks like a credential problem. Only
  `store.ErrUnauthorized` now means 401; anything else is 503. Both halves are
  pinned (`hub/internal/api/dbdown_test.go`) — a bad secret must still be 401,
  or a hub that never says "not you" cannot be diagnosed either. Non-vacuity:
  restoring the blanket 401 fails the outage test with the exact envelope
  `{"error":{"status":401,"message":"unauthorized"}}`.
- `POST /api/v1/connectors/collect` ignores its request body entirely (200 for
  `{`); it is driven by `?apply=1`. Malformed input silently accepted.

**TC-023 closure note (2026-08-09) — the most serious security finding of the sweep.**

**FTP command injection (CWE-93), proven on the wire.** `jlaffaye/ftp` builds
`"DELE %s"` and `net/textproto` terminates it with CRLF; neither validates the
argument. One configured `path` became **two FTP commands** — transcript from
the reverted-fix run:

```
["USER u" "PASS " "FEAT" "TYPE I" "DELE a.txt" "DELE /etc/passwd"]
```

The second command runs with the connection's credentials, outside the verb and
path the flow author was granted. Worse, an injected `PORT`/`EPRT` makes the
**server** dial an address of the attacker's choosing — egress this connector's
own network guard can never see, because it is not the process connecting.
Fixed by rejecting CR/LF/NUL in `path`/`from`/`to`. Nothing legitimate is lost:
FTP pathnames travel inside a CRLF-delimited line, so spaces, unicode, dots and
long paths all still pass.

**Zip-slip in the `list` verbs (sftp and ftp).** Both emitted
`path.Join(dir, entryName)`, and that emitted path exists to be fed into a
following get/delete/rename node. `path.Join` **cleans** a hostile name, so the
next node acted outside the listed directory:

```
entry "../../etc/passwd"      → emitted "/etc/passwd"
entry "data/.."               → emitted "/incoming"
```

Reachable even through `pkg/sftp`, which drops `.`/`..` — it applies `path.Base`
to the RAW name, so a server replying `"x/.."` delivers `".."`. FTP is worse:
entry names are parsed from free-form LIST output, so `/` survives intact. Fixed
by failing the whole listing — not a silent skip, not a rewrite: a rewritten
hostile name produces a file the operator cannot correlate with its source.

**fsconn** — the jail was already correct against every `../` spelling, absolute
paths, symlink escapes and over-long paths. One gap: NUL passed `resolve`
(containment stops at the deepest EXISTING ancestor and never reached the NUL
component), and `put` created the destination's parent directories *before* the
syscall refused — a rejected path with a filesystem side effect. Fixed.

**s3conn / azureblobconn — already safe, now asserted.** Keys never become local
paths; `/` is a display convention within a bucket. Deliberately NOT "fixed":
cleaning a key would address a *different object*, which is the same mistake
inverted. Tests pin that keys reach the API byte-identical.

**Deliberately still accepted** in listings: spaces, NFC *and* NFD unicode,
non-Latin scripts, Cyrillic homoglyphs, RTL-override names, leading `-`,
trailing dots. Display-spoofing is an audit-trail hazard, not a traversal, and
rejecting it would reject legitimate non-Latin filenames.

**Versions bumped and declared `behaviour-change` (ADR-0047 §6):** ftp 0.4.0 →
0.5.0, sftp 0.5.0 → 0.6.0, fs 0.4.0 → 0.5.0. These refuse inputs previously
accepted, and the config surface is unchanged — precisely the case §6 exists
for, and `TestSurfaceStaysCompatible` correctly refused the bump until the
surface was re-recorded.

**~~Reported, not fixed~~ — FIXED 2026-08-10 (TC-032).** S3 `..` reached the
request line unescaped (`/b/../../etc/passwd`). Real S3 treats keys opaquely, so
there is nothing to traverse; the risk is a *normalising reverse proxy* in front
of an S3-compatible endpoint, which resolves `..` by default.

The rule is scoped to exactly that case: a `..` **path segment** is refused only
when a custom `endpoint` is configured. AWS proper accepts the same keys, so no
technically legal AWS key is refused, and a key that merely CONTAINS dots
(`report..final`, `v1.2..3/data`) is untouched. The refusal is loud and explains
both conditions — silently cleaning the key would read a DIFFERENT object and
report success, which is the same mistake inverted. **s3 0.5.0 → 0.6.0,
`behaviour-change`.**

**TC-038 closure note (2026-08-11) — two connectors quietly opted out of the
delivery contract.**

ADR-0002 makes at-least-once a platform-wide fact and pushes the cost onto
sinks: honour the injected idempotency key. Both defects are the same shape —
a connector deciding the question locally, and getting it wrong in the
direction that produces no error.

**amqp** acknowledged each message as its record entered the batch. An ack is a
deletion, so a sink failure, a task timeout or a `kill -9` destroyed messages
that had been delivered nowhere. Acks are now held and flushed in `Close`, and
only when the run ended cleanly — the source reached its own end AND the Pull
stream was not torn down under it. The engine's checkpoint channel is one-way
(ADR-0037: the connector reports a position, the runner decides when to persist
it), so a torn-down stream context is the strongest signal a source has. Held
acks are bounded (`max_unacked`, default 10,000): the run ends early and the
rest of the queue is the next run's work, so a large queue cannot pin unbounded
unacknowledged state in the broker.

**The residual is recorded rather than pretended away:** frames still in flight
when a runner dies between the connector's last Send and the sink's commit are
acknowledged. Closing that needs an ack-back on the connector protocol
(ADR-0007). `ack_mode: "on-read"` keeps the old behaviour for a caller who
prefers throughput to the guarantee, and a misspelled mode is REFUSED rather
than defaulted — whichever policy a typo fell back to, the choice would have
been made by a misspelling.

**smtp** ignored the injected key entirely and generated a random Message-ID per
send. Message-ID is the field RFC 5322 defines for "this is the same message"
and the one receiving systems deduplicate on, so a re-dispatched attempt was
new mail to every system and every person downstream. It is now derived from
the key and the message's ordinal within the task. The key is HASHED into it:
a Message-ID is quoted into bounce reports, threading headers and list
archives, and `sched:<flow>:<tick>` is control-plane metadata that does not
need to travel to every recipient.

Non-vacuity for both: reverting the smtp derivation fails the two-attempt test
with the two differing ids printed; the amqp cases each drive a distinct
failure shape rather than one.

**Versions bumped, `behaviour-change` (ADR-0047 §6):** amqp 0.1.0 → 0.2.0,
smtp 0.1.0 → 0.2.0, db 0.3.0 → 0.4.0, soap 0.3.0 → 0.4.0, azureblob
0.5.0 → 0.6.0.

**TC-036 closure note (2026-08-11) — the hub was holding payload, durably.**

TC-013 asked whether the hub sees payload when a run **succeeds**, and the
answer was no. Nobody asked the failure question, and a failure is where the
data plane is *required* to send the control plane a string.

The composition is what hid it. Every step is defensible alone: a reader quotes
the cell it could not parse, the pipeline wraps that as an `*OpError`, the
runner puts the error in its execution report, the hub writes the report to
`tasks.error` / `direct_executions.error`. Nothing in that chain is a bug. The
result is a customer's card number sitting in the control-plane database after
the run, the flow and the file are gone — and the redactor at
`runner/internal/service` could not help, because it masks **secret values**,
which is a different set.

Measured, against the reverted fixes, through a real runner and a real hub:

```
public.direct_executions ← "4111111111111111-CARD-DO-NOT-LEAK"   (engine, ndjson reader)
public.direct_executions ← "patient-zero@example-hospital-DO-NOT-LEAK.test"  (connector, 422 body)
```

**The rule now applied everywhere** (`engine/record/parseerr.go`): name the
field, the row, the column and the wanted KIND; never the value. It is not new
— ADR-0052 §8 already strips the starlark backtrace for exactly this reason —
it was simply applied to one step type instead of to the data path. Twenty
engine sites and three connector paths were converted; the parse vocabulary is
now seven sentinels (`record.ErrNotInt`, `…Decimal`, `…Timestamp`, …), which
also makes the reason matchable with `errors.Is` — what ADR-0053's `@verify`
needs so it can report a rule id rather than parse English.

**Three carve-outs, decided rather than overlooked:**

- **Field, column and element NAMES stay.** They are schema, they are already
  in the hub-stored flow document, and without them an error locates nothing.
- **`engine/schema` violations keep their values.** Those render into the
  gateway's 400 back to the CALLER — the party that just sent the data. Data
  returning to its owner is not a leak, and ADR-0042 §4 designs for it
  explicitly. The boundary to watch is ADR-0053's `@verify`, whose report goes
  to the hub: its resolved design already says counts keyed by (path, rule).
- **The SOAP faultstring is dropped, and it costs something.** A faultcode is a
  QName from a fixed taxonomy; a faultstring is free text the remote system
  wrote, and the reason a service rejects a record is routinely the record.
  Static reasons ("Authentication failed") are lost along with the echoing
  ones, because the two cannot be told apart at the moment it has to be
  decided. Same for the HTTP status bodies. **The status code is kept in every
  case** — it is metadata, and it is what tells an author whether to fix the
  flow or call the partner.

**What replaces the lost detail:** test-mode capture (ADR-0014) — runner-only,
bounded, redacted, ephemeral, and already the right shape for looking at
payload. It samples *records*, not connector error bodies, so a rejected-body
excerpt is genuinely invisible today. Recorded as follow-up: a `detail` channel
on the connector protocol that lands in the sampler rather than in the report.

**Non-vacuity** (this is the third-session lesson applied to itself): reverting
the ndjson fix and the httpconn fix fails `hub/e2e` with the exact rows above,
and `engine/payloadtest` names the leaked substring. The harness has its own
suite proving it bites — including on a **truncated** marker, because clipping
a leaky error to 24 bytes is the obvious fix and is not one (the engine carried
a `clip()` helper doing exactly that; it is gone). `AssertFree` also **fails on
a nil error**, so a case whose input is quietly accepted cannot pass while
asserting nothing.

**Versions bumped, `behaviour-change` (ADR-0047 §6):** http and soap now report
less in an error than they used to.

### 2f. DAG executor defects (opened 2026-08-09 by TC-005)

ADR-0029's central claim — *any validated topology executes* — was **not true**.
The generative test found five ways it failed. All five were in
`runner/internal/service/dag.go`; none was in validation, so `pkg/flowdoc`
accepted every one of these flows and the runner then failed or hung on them.

**All five are now fixed** (TC-027/028/033/034 on 2026-08-09, TC-029 on
2026-08-10), and the corpus that found them runs unsuppressed.

These are the most serious findings of the whole sweep, and they are exactly
what six hand-built topologies could never have surfaced.

**Closed 2026-08-09 — TC-027 and TC-028 fixed, and the hunt found two more.**
All four share one root cause: `edgeIn` is keyed by the plan edge a pipe
crosses, and **three** functions used that key with two different conventions.
`buildFanOut` registered at the branch's *last* node; `segmentTo` looked up at
its *first*; `inputEdge` at the fan-out. The key now has a documented meaning
and all three agree.

| ID | Defect | Repro | Severity |
|---|---|---|---|
| TC-027 | A fan-out branch that reaches a merge **with no intervening operator** always fails at run time. `buildFanOut` registers the branch pipe under `edgeKey(last, endID)` — which is `edgeKey(mergeID, mergeID)` when the branch is empty — while `inputEdge` looks it up under `edgeKey(fanOutID, mergeID)` | `src → tee[a,m]; a: filter → m; m: merge concat [a, tee] → sink` ⇒ `service: fan-out "t" has no branch feeding "m"`. Confirmed for both tee and router | Deterministic failure; validated flow, refused at run time |
| TC-028 | A fan-out **downstream of a merge that is itself fed by a fan-out** fails **non-deterministically**. `compile()` iterates `plan.Nodes`, a Go **map**, so fan-out build order is random. If the downstream one compiles first it recurses through the merge before the upstream one has registered its branch pipes, falls back to `streamLeaving`→`segmentTo`, and hits an incompatible edge-key convention | `src → tee → 2 filters → merge(concat) → tee → 2 sinks` — **failed 9 of 20 runs of the identical document**, `service: node "a" reads a fan-out branch that terminates elsewhere` | **Non-deterministic.** Same flow, same runner, coin-flip. This is ADR-0029's named enrichment shape |
| TC-029 | ~~The enrichment shape **deadlocks permanently** above ~10 batches~~ — **FIXED 2026-08-10.** A fan-out branch that a blocking merge will not read yet now ends in a governed `stream.SpillBuffer` whose writer never blocks, instead of a bounded pipe (ADR-0029 amendment) | `src → tee → [probe, build] → join → sink` at 12k records: **hung forever**, now completes in ~0.02s with all 12,000 records joined. `runner/internal/service/enrichment_test.go`, deadline-guarded so a regression fails rather than hangs | ✅ **The TC-005 corpus cap is lifted with it**: `topologyRecords` 9 → 12,000, so all 32 generated topologies now exercise multi-batch flow |
| TC-033 | **Nested fan-out with ≥2 operators between parent and child** fails deterministically — same key mismatch, third convention | `node "t2" reads a fan-out branch that terminates elsewhere` | Deterministic refusal of a validated flow |
| TC-034 | **Nested fan-out with exactly ONE operator between: silent data corruption.** The two keys coincidentally collide, so the branch operator is applied a SECOND time on top of a pipe that already carries it | A rename project emitted `{"nid":null}` instead of `{"nid":0}`. **No error.** Filters and pass-through projections mask it entirely | **The worst defect of the sweep.** Not a refusal — wrong records delivered to a customer's system with no signal at all |

TC-033 and TC-034 were not on anyone's list; they surfaced while probing the
shapes around TC-027/TC-028. TC-034 is the one that matters: every other defect
in this register fails loudly. This one succeeds and lies.

**Two consequences worth separating from the bugs themselves:**

1. TC-029 was a flow-control *design* problem (bounded pipe + bounded tee queue +
   a blocking operator that must drain one side first), not a typo. The three
   candidates were: spill the build side, unbounded-buffer it, or reject the
   topology at validation. **Settled 2026-08-10 in favour of the first**, with
   the ADR-0029 amendment this note expected — `engine/stream/spillbuffer.go`,
   a governed buffer whose writer never blocks, selected in
   `runner/internal/service/dag.go` by `needsBuffering`. Rejecting at validation
   was the tempting cheap answer and would have made ADR-0029's central claim
   conditional on the shape the ADR names as its motivating example.
2. **`TaskTimeout` defaulting to 0 turns any executor hang into a permanent
   leak.** Independent of TC-029, a runner should not be able to hold a
   reservation forever because one flow wedged. Worth its own decision.

**Suppressions removed, and replaced with positive coverage.** The generator no
longer avoids these shapes; it *tallies* them (`empty-merge-leg`,
`fanout-below-merge`) and the corpus assertion fails if a future generator
change stops producing them. Absence of a shape can no longer masquerade as 32
green cases.

Measured failure rate for TC-028, the non-deterministic one: **9/20** unfixed
(matching the original report), **110/200** with the other fixes but the
ordering reverted, **0/200** fixed. The regression test runs 20 in-test
iterations, so at ~50% a clean pass is a one-in-a-million accident rather than
luck.

**TC-029 closed 2026-08-10**, and it was the design change this paragraph said
it would be rather than a fix. The join path itself is still untouched; what
changed is what feeds it. A fan-out branch a blocking merge will not read yet now ends in a
governed `stream.SpillBuffer` instead of a bounded pipe. Regression coverage is
`runner/internal/service/enrichment_test.go`, deadline-guarded, so a return of
the deadlock fails the suite instead of hanging it — the distinction that made
this row expensive to hold open in the first place.

### 2g. Test-suite reliability

| ID | Claim | Evidence | Status |
|---|---|---|---|
| TC-035 | The suite gives the same answer under load as it does idle | `hub/e2e`'s two crash-redispatch tests (`TestCrashRecovery`, `TestTheSinkSeesTheSameIdempotencyKeyAfterACrashRedispatch`) **timed out** once during a full `make test` — 155s and 103s against a 20–72s norm — then passed five consecutive times (isolated, package, `-race`, module-wide `-shuffle=on`, full `make test`). Both spawn real `runnerd` and connector subprocesses, and `go test ./...` runs the hub's packages in parallel against one Postgres | ⬜ |

Recorded rather than shrugged off. A test that fails under load is a test people
learn to re-run, and a suite people learn to re-run is one where a real failure
gets waved through. The fix is not a longer timeout — it is either isolating the
process-spawning e2e tests from the parallel package run, or making their waits
condition-based rather than wall-clock. Deciding which needs a reproduction
first, which is why this is a row and not a patch.

### 2e. Hostile and malformed user data (opened 2026-08-09)

**Why this is its own section.** In an iPaaS effectively 100% of the bytes are
user-driven — authored by a customer, or fetched by a connector from a system
neither we nor the customer controls. "The parser is correct on good input" is
not the property that matters; "the platform survives, and says something
useful, on any input" is. The register's existing rows ask whether ADR claims
are enforced. These ask a harsher question: **what happens when the data is
actively trying to break us.**

TC-003 already demonstrated the value: one fuzz target found an unbounded-
buffering bomb in `edi` reachable from ordinary partner traffic, in five
seconds. That was one parser out of five, on one of several ingestion paths.

**The shape of the defence, and where it holds.** The streaming architecture is
itself the primary mitigation: data moves in bounded batches, so a large input
is not a large allocation. The bombs that get through are the ones where a
single *unit* is unbounded — one line, one field, one segment, one element.
That is precisely what the `edi` bug was, and the audit below found the same
shape elsewhere.

| ID | Property | Evidence today | Gap | Status |
|---|---|---|---|---|
| TC-019 | **Every reader bounds a single unit.** One record/line/field/segment cannot be unbounded | `ndjson` MaxLineBytes + MaxDepth ✅ · `xmlf` MaxDepth ✅ · `edi` MaxSegmentBytes ✅ (TC-003) · `csvf` MaxRecordBytes ✅ · **`fixedw` MaxLineBytes ✅** (`bomb_test.go`) | **Closed 2026-08-10. The last one was a real bug, not an audit.** `fixedw` was recorded as "bounded by its layout"; in fact `readLine` fell back to unbounded accumulation whenever a line exceeded the bufio buffer, on the record path as well as `SkipLines`. A source that never emits a newline ran `go test` to its **180-second timeout still buffering**. Now: 256 MiB offered, 1 MiB consumed, 4 MiB allocated against a 1 MiB bound — cost tracks the limit, not the input. `Unseparated` reads a fixed-length record and is bounded by construction | ✅ |
| TC-020 | **Decompression is bounded.** A compression bomb cannot exhaust the runner | `connectors/internal/decompress` (ratio bound, 12 tests) wired into `httpconn`, `azureblobconn` and `s3conn`; `soapconn` bounded separately by `max_response_bytes` applied to the *decompressed* stream | **Closed 2026-08-10. Found a second unbounded connector — `azureblobconn` streamed 7,780,738 records out of 1,822,535 wire bytes, to completion, with no error.** See the closure note | ✅ |
| TC-021 | **A stream that never ends is bounded** — total bytes, total records, wall clock. A source that trickles forever must not pin a runner slot indefinitely | `DefaultTaskTimeout` (6h, no "off") + `runner/internal/service/endless_test.go` — a task is interrupted by the ceiling, and the admission reservation comes back **whichever way it ends** | ✅ **Closed 2026-08-10, and two thirds of the row were the wrong property.** A total-bytes or total-records cap would refuse the work the product exists to do (ADR-0003's exit criterion is a 1 GB stream at bounded RSS) — the same argument the decompression bound settled: volume is not the threat. What matters is the slot, which is precisely what TC-029 leaked | ✅ |
| TC-022 | **Structural depth/width cannot exhaust the stack or the arena** — deep nesting, a record with a million fields, XML entity expansion (billion laughs), pathological schemas | Depth: `MaxDepth` on `ndjson`/`xmlf`, `maxXMLDepth` on `soapconn`. **Width: `maxXMLElements` (`soapconn/width_test.go`)** | 🟡 **soapconn closed 2026-08-10 — 1,600,101 wire bytes allocated 421 MiB and SUCCEEDED; now 35 MiB and refused.** The `engine/schema` half of the same class closed with TC-018 on the same day. Residual: `ndjson`/`xmlf` width is bounded only indirectly, by the per-line and per-segment caps | 🟡 |
| TC-023 | **Path/name handling from a remote listing is safe** — `../`, absolute paths, symlinks, NUL/control characters, zip-slip | `hostilenames_test.go` in all five file/object connectors | **Closed 2026-08-09. Found an FTP command injection (CWE-93) and zip-slip in two listings — all fixed.** See the closure note | ✅ |
| TC-024 | **Encoding hostility degrades, never corrupts** — invalid UTF-8, mixed encodings, BOMs, NUL bytes, lone surrogates. The record model must not silently produce mojibake a customer later trusts | Partly covered by the TC-003 fuzz seeds | No explicit assertion about what a customer *receives* | ⬜ |
| TC-025 | **A single bad record does not destroy the run.** The customer's stated need: "recover/ignore invalid data" | `runner/internal/service/verify_test.go` — `TestABadRecordDoesNotDestroyTheRun` (six records, two rejected, task **completed**) and `TestTheRejectsGoWhereTheAuthorSaid` (the rejects arrive at the destination the author wired, and the valid records do not); `pkg/flowdoc/verify_test.go` for the refusals | **Closed 2026-08-11 — BUILT.** ADR-0053's `verify` node: a router with two arms whose predicate is a compiled schema. The counts test cannot see the arms being swapped (the counter records what the schema said, not which arm a record took), which is why the destination test exists — checked rather than assumed | ✅ |
| TC-026 | **The customer is told what was rejected and why.** Assurance that delivered data was valid | `TestTheRejectionAccountNamesTheRuleAndNeverTheValue` (three distinct (path, rule) reasons, most-frequent first, and the whole task record swept for the rejected value), `TestTheReasonBreakdownIsCappedButTheTotalsAreNot`, `TestARecordFailingSeveralRulesIsOneRejection`, `TestVerificationIsReportedEvenWhenTheRunFails` | **Closed 2026-08-11 — BUILT.** Counts plus rejections keyed by (field path, JSON Schema keyword). `engine/schema.Violation` gained a `Rule` field for it: the existing `Message` quotes the value on purpose (it goes back to the CALLER who sent it, ADR-0042 §4) and is therefore exactly what a hub-bound report must not carry (TC-036) | ✅ |

**TC-022 note (2026-08-10) — the third structural dimension.**

`soapconn` bounded total bytes (`max_response_bytes`) and nesting
(`maxXMLDepth`). Width was invisible to both: cost is O(number of elements) and
an element costs four bytes on the wire. Measured, **1,600,101 bytes of `<a/>`
allocated 421 MiB — 256-276x — and the call succeeded.** Same shape as TC-020,
with structure amplifying instead of gzip.

Two fixes, and the order they were found in is the point:

1. The obvious suspect was `make(map[string][]*xmlNode, len(n.children))` in
   `build`, which pre-sizes buckets to the CHILD count rather than the
   distinct-NAME count — a 400,000-entry map to hold one key, on exactly the
   shape SOAP returns most (a list of identically-named entries). Fixing it
   saved 30 MiB. **That was 7% of the problem**, and assuming it was the answer
   would have closed the row on a real but minor improvement.
2. The rest is irreducible per-element cost across the decoder's tokens, the
   node tree and the record built from it. Unlike decompression this cannot be
   a ratio — elements are only a few bytes each — so the honest bound is a
   count: `maxXMLElements` (100,000, `max_response_elements`), checked as the
   document is read rather than after.

Result: 421 MiB → 35 MiB, refused by name, with a 5,000-element list still
accepted. **soap 0.1.0 → 0.2.0, `behaviour-change`** (ADR-0047 §6).

**TC-017 closure note (2026-08-10) — the fuzzing found no product bug and three test bugs.**

~21M executions across six targets left the gateway's request parsing and the
starlark compiler standing. What it did break was this register's own work:

1. **A vacuous target.** `FuzzIngressNeverForwardsAClientIdentity` passed with
   the identity strip DELETED from `forwardable`. The route it configured had an
   allowlist of `10.0.0.0/8` while the test's peer was `192.0.2.10`, so every
   request 404'd at the allowlist and never reached the forwarding path, and a
   timeout branch swallowed it. The tell was in plain sight — 8 seeds took 14
   seconds — and only the non-vacuity probe caught it. A property test that
   cannot reach the code it targets is worse than no test, because it reports
   success. `TestTheIdentityFuzzTargetActuallyReachesARunner` now guards it, and
   with the strip removed three tests fail.
2. **An over-broad property (gateway).** The target claimed no client header
   value may reach the runner under an `X-Shift-*` name. The fuzzer produced
   `X-Forwarded-For: 10.1.0.0` and the value duly appeared as
   `X-Shift-Client-Ip` — which is ADR-0038's trusted-proxy design working, not a
   leak. "Derived from" and "forwarded verbatim" are different claims; the
   property was narrowed to headers the CALLER named `X-Shift-*`.
3. **An over-broad property (starlark).** `FuzzCompile` asserted that no 64-byte
   run of the input may appear in an error, and the fuzzer produced a 64-byte
   identifier, yielding `undefined: AAAA…`. That is legitimate diagnosis: the
   *script* is authored configuration the hub already stores in the flow
   document, whereas a *record's* contents are payload it must never see.
   ADR-0052 §8 is about the latter. The verbatim check now applies to `Run`
   only; both targets still forbid a backtrace.

Two of those three were the fuzzer correcting the specification rather than the
code — which is the honest outcome to record, and the reason the closure note
says "no product bug" rather than "passed".

**TC-020 closure note (2026-08-10) — a property that held by accident of a dependency.**

The register said this row was closed for `httpconn` in the 2026-08-09 sweep. It
was not closed as a *row*: the audit fixed the connector that had been measured
and did not ask whether the same shape existed elsewhere. It did.

`soapconn`, `s3conn` and `azureblobconn` build the same plain `*http.Transport`.
Go's transport advertises `Accept-Encoding: gzip` on its own and transparently
inflates the reply, so all three owned a decompressor none of them wrote and
none could see in its own source. Whether that was *exposed* came down to
whether the SDK underneath happened to set the header first:

- `soapconn` — **safe, and deliberately so.** `max_response_bytes` is applied to
  the decompressed stream. Measured: 1,043,738 wire bytes claiming 1 GiB cost 41
  MiB and stopped in 99 ms.
- `s3conn` — **safe by accident.** The AWS SDK sets its own `Accept-Encoding`,
  so nothing inflated. Measured: 0 records, 3 MiB, ending in `ndjson: line 1:
  column 1: unexpected character '\x1f'` — gzip's magic number reported as a
  data error.
- `azureblobconn` — **not safe.** The Azure SDK does not set the header.
  Measured: **1,822,535 wire bytes became 512 MiB and 7,780,738 records,
  streamed to completion, ending in a clean `EOF`.** No error, no bound, ~294x
  amplification, and the flow *succeeds*.

Note what the measurement says about instruments: azureblob's bomb allocated
**0 MiB** of retained heap, because the streaming architecture worked exactly as
designed. A memory-based assertion would have called this safe. The cost is
7.8M records of downstream work bought with 1.8 MB of upload, so the honest
measure is records and wire-to-output ratio, not RSS.

Two identical transports, opposite outcomes, decided by a dependency neither
connector controls. That is not a security property; it is a coincidence that
currently holds. All three now disable the transport's compression, ask for gzip
deliberately where they want it, and meter what they get through one shared
`connectors/internal/decompress` — one implementation, because the whole finding
is that three copies drift.

**Versions bumped `behaviour-change` (ADR-0047 §6):** azureblob 0.4.0 → 0.5.0
(refuses what it previously accepted), s3 0.4.0 → 0.5.0 (a gzip object now reads
instead of failing at byte one).

**TC-025/TC-026 were product gaps; they are now BUILT (2026-08-11).** ADR-0053 settles
it, and the shape it does NOT take is the point: a quarantine facility owned by
the platform was designed and rejected, because every version of it grows a
store, a retention policy and an eviction story — a queue holding customer
payload, in a system whose hub must never see payload and whose runners are
disposable. That is the Kafka lesson arriving by a different road.

Instead: verification is a **router whose predicate is a schema**. Rejects take
an ordinary edge to a sink the developer already owns, so retention, encryption
and access control are answered by a destination that already has them. The
platform stores nothing. Opt-in is structural — no node, no change.

The schema is **author-owned and pinned in the flow**, with connector
declarations seeding the editor rather than governing it: a schema supplied by
the source cannot detect that source changing, which is the event verification
exists to catch. Discovery is design-time only; at run time the compiled
validator is built with the plan, so there is no fetch and the per-record cost
is evaluation alone.

**What is still todo is the studio, not the node.** Corrected 2026-08-24; this
line said "only closable once the node is built" for thirteen days after the
node was built. The node has run end to end since 2026-08-11. `pkg/flowdoc`
validates it and compiles its schema through `engine/schema` at publish,
`runner/internal/service/verify.go` executes the two-arm partition, and TC-025
and TC-026 hold both halves.

What has no surface is authoring one. The builder palette in
`hub/internal/api/ui.html` offers tee, router and merge and no `verify`, so the
node is written into the flow document by hand. It needs a schema editor and a
"seed from this connector's declared schema" action, and ADR-0018 already ships
the descriptor the second one would read. That is UI work on a mechanism that
already runs, not an unproven invariant, so it belongs on the studio backlog
rather than in this register.

### 2b. ADR-specific invariants

| ID | Claim / ADR | Evidence today | Gap | Status |
|---|---|---|---|---|
| TC-009 | A batch from `Source.Next` is valid only until the next `Next`/`Close`; retaining requires `record.CopyValue` (ADR-0004, CLAUDE.md "Engine contracts to preserve") | `engine/batchtest` over `record.(*Batch).Poison()`, wired as `lifetime_test.go` in `engine/stream` and all five format readers (`ndjson`, `csvf`, `edi`, `xmlf`, `fixedw`) | **Closed 2026-08-09.** No production retainer found. The harness caught a defect in **itself** first: scribbling alone did not catch a deliberately-planted retainer, because a source reuses one batch, so the refill landed on the same arena and the stale pointer read the NEW record — plausible, wrong, and identical to the unpoisoned run. `Poison` now also releases the chunks, and that non-vacuity test is permanent. `docs/test-plan.md`'s ✅-on-code-review corrected | ✅ |
| TC-010 | Idempotency keys are **stable across re-dispatched attempts** (ADR-0002) | `hub/e2e/idempotency_test.go` (sink-visible, across a SIGKILL redispatch) + `hub/internal/store/idempotency_test.go` (both re-dispatch paths, byte-for-byte) | **Closed 2026-08-09.** No bug — the key is genuinely stable. See the closure note | ✅ |
| TC-011 | Admission is governed by real resource signals, **never fixed task-count caps** (ADR-0005) | `runner/internal/service/admission_test.go` — 40 tasks must be resident at a shared barrier simultaneously; peak residency asserted | **Closed 2026-08-09.** No bug. Non-vacuity: a 4-slot semaphore in the admission loop fails it with "admission is gating on a count, not on resources" | ✅ |
| TC-012 | Every API error carries the machine-readable envelope + version (ADR-0023) | `hub/internal/api/routesweep_test.go` — routes enumerated from `api.go` by `go/ast`, swept set asserted **==** registered set, 89 routes / 169 subtests | **Closed 2026-08-09. Found a real ADR-0023 gap — fixed:** every 401 answered `{"error":"unauthorized"}` (a string where the ADR specifies an object) as `text/plain` | ✅ |
| TC-013 | Test-mode capture is runner-only; the hub never sees payload (ADR-0014) | `hub/e2e/capture_test.go` — capture on, marker swept from every row of every hub table (raw, hex, base64), hub logs and runner output, with positive controls | **Closed 2026-08-09.** No payload reaches the hub. Ephemerality proven by ring eviction (capture 404s after 520 filler tasks) | ✅ |
| TC-014 | `runner/internal/task` ring store: bounded eviction, no aliasing, accurate totals | `runner/internal/task/task_test.go` — 15 behaviour-named tests, 86% → 98% and no longer incidental | **Closed 2026-08-09.** Found four defects; **two fixed** (in-flight gauge leak on eviction, terminal tasks re-counted), two recorded. See the closure note | ✅ |

### 2c. Process / gate integrity

| ID | Claim / ADR | Evidence today | Gap | Status |
|---|---|---|---|---|
| TC-015 | `check` depends on `cover`, **not** `test` (ADR-0022 §1 as written) | ADR-0022 amended 2026-08-09 with the reasoning; `Makefile` unchanged | **Closed — resolved in favour of the code.** `cover` sets `SHIFT_COVERAGE=1`, which skips the connector-subprocess and `hub/e2e` tests. Implemented as the ADR read, the gate would never have run the proofs of the doctrine (crash recovery, exactly-once, signed artifacts, secrets-never-at-rest, payload-never-to-hub). The double unit run is the price | ✅ |
| TC-016 | Every gated package meets a floor; floors only rise (ADR-0022 §1) | `coverage.thresholds` — `default 80`, with the reasoning recorded in-file | **Closed 2026-08-09.** Every existing package already carries an explicit floor, so the default governs exactly one thing: a NEW package, which used to land ungated and stay that way. A package that genuinely cannot reach 80 still may carry a lower floor — as an explicit line with a reason, not by default | ✅ |

---

## 3. Checked and adequate — do not re-litigate

Swept in pass #1 and found genuinely enforced. Listed so a later sweep skips
them; if one of these regresses, the row moves back into §2 with the date.

| Area / ADR | Why it clears |
|---|---|
| Starlark code step (ADR-0052, ADR-0017 tier 1) | Strongest suite in the repo. Off-by-default, sandbox escape, fuel exhaustion, recursion refusal, unbounded result, determinism, cross-record state leakage, payload-free errors, no config/secret reach, `print` sinkholed, deadline abandonment, panic containment, exact decimal edges/overflow, full script-visible surface pinned. The one absence is fuzzing the script text itself (⇒ TC-003) |
| Runner↔hub mutual TLS (ADR-0044) | mTLS-only refuses a bearer secret and refuses to *issue* one; identity persistence, reuse, unregistered-token path, cost, end-to-end |
| Secrets never at rest / never in logs (ADR-0010, ADR-0035) | `hub/e2e/TestSecretsNeverAtRest` + `TestNoLogKeyNamesACredentialOrPayload` (AST-level) + redactor unit tests + `TestSecretRedactedFromTaskError` |
| Exactly-once scheduling (ADR-0012) | `hub/e2e/TestScheduleFiresExactlyOnce` against real Postgres, plus `TestPassConcurrentExactlyOnce` and `TestConcurrentClaimExclusive` at the store layer |
| Crash recovery / lease integrity (ADR-0002, ADR-0009) | kill-9 e2e; `TestATaskCannotBeTouchedByARunnerThatDoesNotHoldItsLease` (`hub/internal/api/runnercert_test.go`), `TestCheckpointFromAnExpiredLeaseIsRejected` (`hub/internal/store/checkpoint_test.go`), `TestDeliveryAtMostOnceCapsAttempts` (`hub/internal/store/store_test.go`) |
| Payload never touches the hub (ADR-0016, ADR-0038) | `TestWebhookIngressReportedAsMetadataOnly` asserts the distinctive payload appears in nothing the hub stored (capture path excepted ⇒ TC-013) |
| Gateway poll registry (ADR-0038) | `gateway/internal/runners/registry_test.go` — the set of runners polling IS the set available, so the races are the interesting part: `TestPollTimeoutUnparksTheRunner` and `TestWorkHandedOverAtTheInstantOfTimeoutIsNotLost`, where a request dispatched in the same instant a poll expires must still reach the runner rather than leave the caller waiting out the delivery timeout |
| Operational logging (ADR-0046) | `pkg/shiftlog` conformance suite: gateway copy holds the same schema, gateway module stays dependency-free, every log call carries an `event`, canonical key spelling, nothing else writes stdout, no `log.Fatal` in binaries |
| Connector versioning, yank, retention, pins (ADR-0047) | `retention_test.go` at both the store and api layers; `pins_test.go` at the store layer and in `pkg/flowdoc` (where a pin is parsed); `eol_test.go` at the api layer. Yank names the flows still pinned |
| Signed-artifact supply chain (ADR-0011, ADR-0018) | `hub/e2e/TestSignedArtifactPath` end-to-end incl. v2 descriptor; `consign.Verify` fuzzed for never-false-accept |
| Test tier / test-only shapes (ADR-0048) | `pkg/flowdoc/testonly_test.go` + test-marked dispatch |
| Rate limiting (ADR-0021) | `TestRateLimitRejectsFloods`, `TestRunnerRealmRateLimited`, `TestConcurrentAllowIsRaceClean` (both limiters) |
| Race + order dependence | `-race` always on; `make test` runs `-shuffle=on -count=1` (added 2026-07-21) |

## 4. Deliberately not tested (➖)

Nothing yet. Same discipline as the reasoned comments in `coverage.thresholds`:
when a row lands here it carries *why* a test would move a number rather than
establish a behaviour, so the decision is made once rather than annually.

## 5. Suggested order

Not a schedule — the order that buys the most per unit of work.

Rows 1-6 are the original ordering, all now done. The 2026-08-10 ordering that
replaced them follows, pruned to what is still open.

1. ~~**TC-001** goroutine leaks~~ — **done 2026-08-09**; found a production leak on the first run, as expected
2. ~~**TC-009** batch-lifetime poisoning harness~~ — **done 2026-08-09**
3. ~~**TC-003** fuzz the format readers~~ — **done 2026-08-09**; found the `edi` memory bomb
4. ~~**TC-011** + **TC-010**~~ — **done 2026-08-09**; both claims now falsifiable
5. ~~**TC-008** fault injection~~ — **done 2026-08-09**; unblocked TC-012 and restored the hub/api floor
6. ~~**TC-005** generative topologies~~ — **done 2026-08-09**; found 5 DAG defects, one of them silent

The order agreed on 2026-08-10 held items 7 through 15, and all but four of them
are closed. Pruned 2026-08-23, with the closures kept as a record:

- **2026-08-10** — TC-029 (the join build side spills), TC-017 (fuzz gateway
  ingress and starlark script text), TC-018 (`$ref` memoisation), TC-019
  residual, TC-021, TC-030, TC-031, TC-032, and the soapconn half of TC-022.
- **2026-08-11** — TC-025/TC-026 **built**, not merely tested: the `verify` node
  exists end to end (document model + validation in `pkg/flowdoc`, two-arm
  partition execution in `runner/internal/service/verify.go`, counts reported to
  the hub through the opaque result JSON). What stays deferred there is the
  STUDIO surface for authoring it — schema editor, "seed from connector" — which
  is UI work on a mechanism that already runs. Closed the same day: TC-036
  (payload in failure messages), TC-037 (connector environment), TC-038/039/040
  (connector delivery, credential transport, config-chosen host).
- **2026-08-23** — TC-002 (metric-name conformance), whose tests had in fact
  landed on 2026-08-09. The row was stale, not the work, which is its own small
  lesson about a register nobody prunes.

What genuinely remains:

7. **TC-022 residual** — `ndjson` and `xmlf` width. Both are bounded only
   indirectly today, by the per-line and per-segment caps, which is the same
   accident-rather-than-property shape the TC-020 note describes
8. **TC-007** hub-schema half — `Store.Migrate` is only ever applied to an empty
   database. No populated v(N−1) upgrade, no immutability check on released
   migration files, and 25 migrations now depend on both
9. **TC-024** encoding hostility — what a customer *receives* when the bytes are
   invalid UTF-8, mixed encodings, BOMs or lone surrogates
10. **TC-035** e2e load sensitivity — a suite people learn to re-run is a suite
    where a real failure gets waved through
