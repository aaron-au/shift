# SHIFT — iPaaS platform (Go)

Hub-and-spoke Integration Platform as a Service. Goal: a provisionable, enterprise-grade iPaaS rivaling webMethods/Workato/Boomi, differentiated on **performance** (streaming, memory-efficient, disk-light transformations) and on being **developer- and AI-friendly**.

## Project status — read this first

**Clean rebuild in progress (decided 2026-07-19).** The 2025 prototype was reviewed (`docs/REVIEW-2026-07.md`), judged a successful learning exercise but not a foundation, and moved wholesale to `_archive/`. New code starts fresh in this repo following `PLAN.md` and the ADRs in `docs/adr/`. Nothing in `_archive/` should be extended or imported — it is reference-only.

**Locked decisions (see `docs/adr/` for full context):**
1. Connectors = gRPC subprocesses (go-plugin pattern), signed artifacts; WASM (wazero) for user transforms later. Never Go native `plugin`. (ADR-0001)
2. The HA hub owns task durability (Postgres queue + leases via SKIP LOCKED); runners are **stateless** disposable workers; hubs deploy cloud or local — "offline" means "local hub". At-least-once semantics ⇒ step idempotency keys in the engine contract. (ADR-0002)
3. Milestone 1 = streaming engine + `shift-bench` benchmark harness, before any distributed machinery. Exit: 1 GB stream at bounded ~100 MB RSS. (ADR-0003)
4. First-class workloads: JSON APIs, CSV/fixed-width, XML/EDI, DB sync/CDC ⇒ hierarchical typed record model, batch-based pull pipelines, streaming parsers, no `map[string]interface{}` on the hot path. (ADR-0004)
5. Hub control API = HTTP/JSON on stdlib mux, two auth realms (humans: OIDC — generic, any IdP — with a break-glass admin token; runners: single-use registration token → hashed bearer secret), long-poll lease claims with reap-at-claim, zombie-result rejection; runner lease intake is capacity-gated. Runner secrets stored as SHA-256 only. (ADR-0009) **Authorization is ADR-0054**: a verified identity is admitted only by an `identity_grants` row (subject / verified email / IdP group, most-privileged-wins within the group kind); no grant ⇒ 403 and NO user row. Routes require one permission (`hub/internal/perm`), never a role — `flows:write` ≠ `flows:publish`, and `secrets:write`/`users:admin` are admin-only. Bootstrap = break-glass token or `SHIFT_HUB_BOOTSTRAP_ADMIN` (inert once any grant exists).
6. Tenancy = `store.WithAccount(ctx)` set by every auth middleware; user secrets = envelope encryption (per-secret DEK, pluggable KEK) with **runner-pull** resolution of `{"$secret":"name"}` refs — plaintext never in the queue, task reads, or logs. (ADR-0010)
7. Connector registry: Ed25519 signatures over a canonical manifest (`pkg/consign`); publisher private keys never server-side; runners verify fail-closed (`connstore`, re-hash on every use); `SHIFT_REQUIRE_SIGNED=1` disables local-Dir trust. (ADR-0011)
8. Scheduler: DB-owned exactly-once — advisory lock + SKIP LOCKED + atomic tick advance + `sched:<id>:<tick>` idempotency keys (the `sched:` key prefix is reserved); Postgres `now()` is the only clock; UTC crons; only published versions fire. (ADR-0012)
9. Flow model v2: a **step graph** with typed outcome edges — `onSuccess`/`onComplete` happy path, `onFailure` error handler (dead-letter). Linear source/ops/sink kept as sugar; both lower to one validated `Plan`. Engine `OpError` tags failures by step id; per-step-id telemetry. (ADR-0013). **Flow model v3 (ADR-0029) is built on top and is the current model**: the data path is an executable DAG — `tee`/`router` fan-out, `merge` fan-in (`concat` + spilling keyed `join`). v2 is the degenerate single-chain DAG and runs unchanged. Any validated topology executes — nested fan-outs and mixed fan-out/fan-in included — via `runner/internal/service/dag.go` (segments joined at tee/router/merge, `stream.Pipe` between stages — except where a branch feeds a keyed `join` whose sibling reconverges, which takes a governed `stream.NewSpillBuffer` instead, because a bounded pipe there deadlocks: the join drains one side whole before it reads the other, TC-029). **Record verification (`verify`, ADR-0053) is BUILT**: a router with two arms whose predicate is a pinned, publish-time-compiled JSON Schema — the `invalid` arm is mandatory (nowhere to put rejects would mean losing them quietly), rejects take an ordinary edge to a sink the author owns (no platform store), and each node reports counts keyed by (field path, rule) to the hub, never values.
10. Connector capability policy: per-deployment allow/deny (cloud hubs hide dangerous connectors — rejected at deploy, invisible in list/resolve). Name-based, hub-wide. (ADR-0015)
11. Trigger & ingress: two planes — control (hub↔runner, metadata only: lease, config sync, execution reports) and data (ingress→runner, runner→source; **payload never touches the hub**). Webhooks are push triggers on a runner (`@webhook` source, async), reported to the hub as metadata. **Runners bind privately in every deployment (ADR-0038 supersedes ADR-0016 here)** — the sole public component is the optional DMZ-deployable **`shift-gateway`** (third app, `gatewayd`): TLS termination, caller auth, filtering/allowlists/rate limits, and routing to an available runner via ADR-0030 groups. It holds no DB connection, no KEK, no user secrets and no durable payload; explicitly **not** a WAF, not a plugin host, not a queue (no runner ⇒ 503). Absent by default: pull-only deployments carry zero inbound attack surface. (ADR-0016, ADR-0038)
12. Test-mode data capture: an engine `Sampler` hook takes a bounded, secret-redacted, runner-only, ephemeral sample of each stage's output; hub never sees payload. (ADR-0014)
13. Custom code: two tiers. **Tier 1 `starlark` is BUILT (ADR-0052)** — in-process `go.starlark.net`, fuel-metered, no I/O, no `load()` (so no supply chain at all), deterministic (at-least-once makes a varying transform a correctness bug), values adapted over `record.Value` rather than materialised, exact decimal arithmetic in-script, script errors redacted from hub-visible reports, and **off unless `SHIFT_ALLOW_CODE_STEPS=1`** — the sandbox bounds blast radius, not authority. Who may author a code step is now bounded by ADR-0054 (`flows:write`), which closes issue #16 for the control plane; the sandbox still assumes the author is not trusted. Tier 2 `python` out-of-process (connector subprocess, wheels-only, signed bundles) stays deferred; `subflow` reserved. (ADR-0017, ADR-0052)
14. Connector config-schema discovery: connectors declare a per-action JSON Schema (`sdk.Connector.Schemas`); it travels as a signed, opaque **descriptor** blob bound into `consign.Manifest` (v2 message; byte-identical v1 when absent). Connectors self-describe (`<binary> describe` + `Describe` RPC); the hub stores + serves it (`resolve`/`list`) so the studio builder renders config forms with **no runner online and no payload plane**. Hub never parses it; verify fail-closed. (ADR-0018)
15. Studio is a **canvas builder** in an "OS-lite" **windowed shell** (dock + draggable/resizable app windows; builder + tasks side by side), authored in **vanilla JS, no build step**. Node positions ride in an optional presentational `flowdoc.Document.Layout` (ignored by validation/`Plan`/engine). `pkg/flowdoc` validation stays authoritative — the builder surfaces 422s, never re-implements them. Visual polish is a deferred series. (ADR-0019)
16. Connector operation model: a connector = **one canvas node**; the author picks a **verb** from a dropdown and the node's source/sink role follows the action's declared `direction` (never chosen up front). Side-effecting verbs are **config-driven sources** (path on the node, emit a status record); `put`-style verbs are the sink. Built-in **`@discard`** sink (connector-free, side-effect-free terminal, sink-only, auto-appended by the studio) lets a single-verb flow satisfy "happy path ends at a sink". Built-in **`@response`** sink + **synchronous run** (`Service.RunSync` + `POST /api/flows/run`) return a flow's output to the caller in the same HTTP response (NDJSON, bounded; runner-side, payload never at hub) — the sync direct-execution path. **Phase 2 (designed, deferred):** request-reply action shape (mid-flow call emitting a response, the remaining engine/SDK addition), verb/HTTP-status naming. (ADR-0024)

## Doctrine (non-negotiable for new code)

- **Hub-and-spoke:** the HA Hub is the control plane (identity, design studio, durable task queue, registry) and never touches payload data; stateless Runners lease work, execute streams, and are disposable at any moment. The hub↔runner wire is **HTTP/JSON long-poll** (`POST /lease`, pull/lease model — ADR-0009), and the dashboard **polls**; there are **no WebSockets** in the control plane. This is deliberate (v0's WebSocket hub was the pain documented in "Lessons"); don't reintroduce WS without a superseding ADR. See `docs/reviews/2026-07-external-checklists.md`.
- **Streaming data plane:** inter-step data moves as `io.Reader`-based streams / typed record batches. No whole-payload `map[string]interface{}` buffering. Spill to disk only above an explicit memory watermark, into a single spill store — never thousands of small files.
- **Container-first:** everything ships as OCI images; low disk footprint by default. A self-contained "just runs" mode may persist artifacts, but efficiently (single embedded store, not file sprawl).
- **Connectors are out-of-process:** never compiled into the runner binary, never Go native `plugin` `.so` (the prototype proved that a dead end — toolchain lock-in, no unload, RCE-shaped distribution).
- **Encrypted by default:** TLS everywhere, OIDC on the hub, token-based runner registration, secrets encrypted at rest and never echoed into payloads, results, or logs. Auth exists from the first commit, not bolted on.
- **Logs are structured, on stdout (ADR-0046):** `pkg/shiftlog` for hub/runner; the gateway keeps its own copy so its `go.mod` stays dependency-free, and a conformance test holds the two to one schema. Every record carries `component`/`version`; lifecycle records carry a stable `event` name — alert on `event`, never on `msg`. Never log payload, secrets or tokens.
- **Honest metrics:** per-step CPU/allocation profiling from real sources; never wall-clock-as-CPU or global MemStats deltas.
- **Resource-governed concurrency, no arbitrary limits (ADR-0005):** every task gets its own goroutine(s); a coordinator goroutine orchestrates but never executes; admission is governed by real resource signals (memory watermark, CPU, scratch headroom), never fixed task-count caps. A task must never wait on another task unless the machine is genuinely out of resources. Per-stream buffer bounds are flow control within a task, not gates between tasks. Horizontal runner scale is unbounded by design. Backpressure and send-buffer overflow are handled explicitly (never silently dropped).
- **Security gates on every push (ADR-0006):** `make check` = govulncheck + gosec/staticcheck/errcheck (golangci-lint) + gitleaks + `actionlint` (GitHub Actions workflow lint, fail-closed — `make check` doesn't otherwise cover CI YAML) + `scripts/check-action-pins.sh` (every workflow `uses:` must be a full 40-hex commit SHA with a `# vX.Y.Z` comment; a branch/tag ref fails the gate — it self-tests on every run so it cannot rot into a no-op. Gate tool versions are pinned, never `@latest`, in the CI `env:` block AND the matching `Makefile` variables; table in `docs/dev/08-release-ops.md`) + `go test -race` (`test`) + fmt + `tidy-check` (runs `go mod tidy` per module and fails on any diff, so a dependency cannot arrive undeclared) + the **per-package coverage gate** (`cover`, ADR-0022 — floors in `coverage.thresholds`, ratchet with `make cover-bump`; deterministic via `SHIFT_COVERAGE` skipping timing-flaky subprocess/e2e tests) — identical locally (pre-push hook), and in CI. Findings are fixed or suppressed inline with justification; issue counts are uncapped (the defaults truncate at 50/linter and 3/message, silently). **`depguard` enforces the module-boundary doctrine below as a build gate** (connectors → sdk → engine; hub/runner never import sdk or the engine payload plane; engine/pkg are leaves) — a forbidden import fails `make lint`. **`exhaustive` is the enum gate**: a `switch` over a named enum must name every member, and a `default:` clause does NOT count as exhaustive (`default-signifies-exhaustive: false`) — that setting is the point, because the defect is an enum growing a member while a `default:` silently handles it as whatever the default assumed (it caught exactly that: temporal `record.Kind`s rejected by their own JSON schema, `docs/dev/02-engine.md`). A genuinely total default says so with `//exhaustive:ignore` on its own line plus the reason; "if you cannot state why the default is total, that is the finding". Full linter set and rationale: `docs/dev/05-conventions.md`. **Before pushing, run `golangci-lint cache clean && make check`** — a stale lint cache can hide findings the pre-push hook then rejects, and can also fabricate them (15 phantom `SA5011`s, all gone cold).
- **Tests from commit one.** The prototype's zero-test state is how simulation code and data races survived unnoticed. `-race` is always on in test runs.
- Go stdlib `net/http`; no heavy frameworks. Parameterized SQL only. No shared filesystems for runner clustering.

## Documentation map

| Doc | What it is |
|---|---|
| `docs/dev/` | **Internal developer docs** — how everything operates together (architecture, engine, connector protocol, runner, conventions). Read these first; keep them in lockstep with code (standing rule). `10-testing.md` is the testing practice guide: how to write a test that can actually fail, and what to sweep next. |
| `PLAN.md` | The rebuild plan: topology, milestones M0–M7 with exit criteria, standing rules. |
| `docs/adr/` | Architecture Decision Records — locked decisions with context. Deviations require a superseding ADR. |
| `docs/assurance/` | **Assurance registers** — not decisions. `test-conformance.md` tracks, per ADR invariant, whether a test exists that would *fail* if the invariant broke (checked / todo / done, IDs `TC-nnn`). §3 records what a sweep already cleared, so it is not re-litigated. Read before proposing new tests. |
| `docs/REVIEW-2026-07.md` | Review of the prototype + viability study that triggered the restart. §5 lists what to carry forward and the decision sequence for the rebuild. |
| `docs/ARCHITECTURE.md` | As-implemented map of the **archived prototype** (now under `_archive/`). Reference for how things used to work. |
| `docs/reference/schema-v0.sql` | The prototype's 13-table Postgres schema — the best asset from v0; target data model for the hub (needs audit + secrets tables added). |
| `_archive/plan.md`, `_archive/agents.md`, `_archive/*_spec.md` | Original design docs. Directionally right, stale in specifics (RPC contract, library picks, Kafka never belonged). |

## Layout

```
engine/     Streaming data plane (M1, done — see docs/bench-M1.md for proven numbers):
  record/     hierarchical typed Values in arena-backed Batches; 0-alloc steady state; compiled Paths;
              ADR-0051 exact kinds (decimal/timestamp/date/time) in free alignment padding, exact
              128-bit Compare + ExactSum, ScalarBits for per-group state
  stream/     pull pipelines: Project/Filter/Coerce/Flatten + spillable Aggregate; per-op metrics
  format/     ndjson (hand-rolled tokenizer, differential-tested vs encoding/json; + JSONReader:
              streams a standard JSON array/object/value stream, reusing the ndjson value parser), csvf,
              xmlf (streaming reader + inverse writer, so XML round-trips), edi (X12/EDIFACT, one record
              per SEGMENT, delimiters discovered from the interchange; structure not semantics, read-only),
              fixedw (column-positional; layout is config, not self-describing; zoned/overpunch decimals
              and implied scale; refuses short records and over-wide values rather than truncating)
  schema/     the ADR-0053 verify compiler: a JSON Schema subset compiled once at publish into a
              validator that judges a record.Value directly (never its JSON rendering), reporting
              violations keyed by (field path, rule). $ref targets are memoised, MaxViolations
              bounds a report, and the temporal kinds are named explicitly so a CSV date and the
              same date through NDJSON get the same verdict. Imported by pkg/flowdoc (publish-time
              compile) and runner/internal/{service,gwclient}/verify.go (run time)
  spill/      single-file unlinked scratch store + compact binary Value codec
  mem/        watermark Governor (TryReserve fail == spill signal)
  batchtest/  batch-lifetime enforcement (TC-009). Wrap a source; it destroys each batch
              the instant its lifetime ends, so a reader/operator that retains across
              batches fails its own existing assertions. `record.(*Batch).Poison()` is the
              primitive — it scribbles AND releases, because reuse alone hides the bug
  payloadtest/ error-message payload gate (TC-036). `AssertFree(t, err, marker)` fails if an
              error quotes the data it rejected — and fails on a NIL error, so a case whose
              input was quietly accepted cannot pass while asserting nothing. Catches
              truncated echoes: clipping a leaky error is not a fix
  leaktest/   stdlib-only goroutine-leak detector (TC-001). `TestMain(m) { leaktest.Main(m) }`
              fails a package whose tests leave goroutines running. Identity diff, not a
              denylist. NOT goleak: engine + gateway go.mod are zero-dependency by doctrine,
              so the gateway keeps a verbatim copy (drift-tested in pkg/shiftlog)
  cmd/shift-bench/  the proof harness; run with -max-rss to enforce exit criteria
sdk/        Connector SDK (M2, done — see docs/bench-M2.md: 1.32x subprocess overhead):
  sdk.go/server.go   author side: SourceAction/SinkAction + Serve (UDS, token auth, graceful stop);
                     M5.5: per-action config Schemas + Describe RPC + `describe` CLI mode → signed
                     descriptor (ADR-0018)
  host/              runner side: Launch/Attach, handshake-as-readiness, stream.Source/Sink adapters,
                     Describe/ExtractDescriptor (publisher-side schema extraction)
  sdktest/           in-process wire-protocol test harness for connector authors
  connectorpb/       generated from proto/connector/v1 (make proto to regenerate)
connectors/ Twelve connector binaries (cmd/shift-connector-*): amqp, azureblob, db, fs, ftp, gen,
            http, redis, s3, sftp, smtp, soap — logic in connectors/internal/<name>conn, format
            selection shared through connectors/internal/fileformat. Two set the pattern the rest
            follow: http (streaming GET source — NDJSON or standard JSON array/object, chosen by
            response Content-Type; NDJSON POST sink; SSRF guard), and sftp (get source + atomic put
            sink (ndjson/csv via engine/format) + list source + config-driven delete/mkdir/rmdir/
            rename sources (path/from-to on the node, emit a status record, idempotent); mandatory
            host-key verification + network guard fail-closed. Verbs presented as one node + verb
            dropdown, ADR-0024)
proto/      gRPC contracts (ADR-0007: batches cross as opaque binary frames, never per-record proto)
gateway/    gatewayd (ADR-0038, in progress — see docs/dev/09-gateway.md): the OPTIONAL, sole
  internal/{config,runners,ingress}   publicly reachable component, DMZ-deployable. Stdlib-only by
  internal/{adopt,leaktest}           depguard rule (a security property: this is the one box in a
                                      DMZ). Nothing in the DMZ initiates inward — hub PUSHES config,
                                      runners LONG-POLL for work, so the set of runners polling IS
                                      the set available (no liveness table, no dead backends, and
                                      admission+load-balancing from one mechanism). No runner ⇒ 503,
                                      never a queue. Built: config model, poll registry, ingress
                                      (auth/allowlist/headers/route/stream), runner-facing control
                                      listener (poll/deliver), label-selector placement, strip-then-
                                      stamp identity, and the runner side (runner/internal/gwclient).
                                      Proven end to end: deploy/k8s runs the gateway under a deny-ALL
                                      -egress NetworkPolicy and it still serves. Benchmarked
                                      (docs/bench-gateway.md): 0.22ms p50 / 0.71ms p99 platform overhead
                                      (instant backend, single caller — the row with nothing to
                                      mis-estimate); 20,066 req/s on one gateway over HTTP/2, 27,130
                                      over HTTP/1.1; 0 transport errors, and 503s once capacity is
                                      exceeded (shedding, by design). The req/s figure is gateway
                                      DISPATCH, not executions — ~9,300 real executions/sec on one
                                      runner is the number to quote for work done. Control listener is
                                      mTLS and FAILS CLOSED
                                      off-loopback without an identity — a shared secret is no longer
                                      accepted there (runner impersonation = payload interception);
                                      SHIFT_GATEWAY_CONTROL_TOKEN is loopback-only and setting it on
                                      a non-loopback -control STOPS THE PROCESS (TC-064).
                                      Hub adoption + config push are BUILT and proven in deploy/k8s
                                      (hub/internal/{gwsync,gwpush} → gateway /pair,/adopt,/config):
                                      the gateway holds no routes, roster or certificate of its own,
                                      and adoption is now the ONLY way it gets an identity — the
                                      -identity bundle, gateway/internal/identity and the -config
                                      bootstrap file are deleted (ADR-0041 §2 superseded by ADR-0049).
                                      A runner pins each gateway's hub-assigned id — hub-issued
                                      gateway certs carry no SAN, and chain-only would trust every
                                      runner in the fleet. Not yet: hub-generated install material
                                      (gateway records + install tokens are still hand-copied),
                                      proxy routes (ADR-0040 draft).
runner/     runnerd (M3a+M3b+M4b, done — see docs/dev/04-runner.md): flow docs → engine pipelines,
  internal/{flow,connpool,task,service,api}   resource-governed admission (ADR-0005), connector pool,
  internal/gwclient                           gateway intake (ADR-0038): polls each gateway OUTBOUND,
                                              capacity benchmark (ADR-0008), embedded dashboard on :8340
                                              runs the named flow, delivers the response — so a runner
                                              behind deny-all ingress still serves public HTTP
  internal/starlarkop                         `starlark` code step (ADR-0052/0017 tier 1): in-process,
                                              fuel-metered, no I/O, no load(), deterministic; values
                                              ADAPTED over record.Value (never materialised); exact
                                              decimal arithmetic in-script; OFF unless
                                              SHIFT_ALLOW_CODE_STEPS=1 (fail closed)
  internal/{hubclient,leaseloop,connstore}    hub lease intake (M3b): capacity-gated claims, heartbeats;
                                              M4b: per-task secret resolution, signed-artifact fetch+verify
                                              (fail closed), persisted credentials (SHIFT_HUB_CRED_FILE)
  internal/{auth,ratelimit,webhook,bind,telemetry}
                                              the control surface and what runs over it: auth (HTTP Basic
                                              + roles behind an Authenticator, so bearer/OIDC/mTLS drop in
                                              later), ratelimit (ADR-0021 token bucket), webhook (the
                                              direct-execution hook registry the hub syncs), bind (merges
                                              ADR-0034 connections and resolves {"$secret":…} — ONE call
                                              on all four execution paths), telemetry (ADR-0020 metrics
                                              from the in-memory snapshot; no payload, no secret values)
hub/        hubd (M4a+M4b, done — see docs/dev/06-hub.md): Postgres store (migrations 0001–0025,
  internal/{store,api,pgtest}                 embedded), SKIP LOCKED queue + leases + attempt history,
  internal/{oidcauth,kek,secrets,scheduler}   runner registration, flow versions + publish workflow, OIDC
  cmd/{hubd,shift-bootstrap}                  realm + tenancy, envelope secrets, connector registry (signed),
                                              HA scheduler (exactly-once), embedded dashboard on :8400;
                                              M5.5: studio = canvas flow builder in an OS-lite windowed
                                              shell + connector config-schema discovery served for
                                              schema-driven config forms (ADR-0018/0019, vanilla no-build);
                                              e2e: crash recovery, exactly-once schedules, signed artifacts
                                              (v2 descriptor supply chain), secrets-never-at-rest (hub/e2e)
pkg/        flowdoc (flow document model + validation + {"$secret":...} refs — shared hub↔runner;
              M5a: step graph with outcome edges — onSuccess/onComplete happy path, onFailure
              error handler — linear source/ops/sink kept as sugar; both lower to one Plan; ADR-0013;
              M5.5: optional presentational Document.Layout for builder node positions, ADR-0019),
            consign (Ed25519 artifact signing + v2 descriptor digest — hub/runner/CLI; ADR-0018),
            shiftlog (the structured-log schema of ADR-0046, plus the conformance suite that holds
              the gateway's verbatim copy to it), httpsec (response-hardening headers shared by the
              hub's and the runner's HTTP surfaces so the two cannot drift),
            boomi + cmd/shift-boomi-analyze (read-only Boomi export analyzer: parse, classify,
              report what SHIFT can express today — no translation, ADR-0032), buildinfo
deploy/     compose.dev.yml (dev Postgres), compose.yml + docker/ + dex/ (the M4b "just runs"
            bundle — `make up`; see deploy/README.md for the exit-criterion walkthrough),
            k8s/ (namespaces, hub, gateway, runner and the NetworkPolicy that proves the DMZ
            claim — the gateway serves under deny-ALL egress; walkthrough in deploy/k8s/README.md)
_archive/   The complete 2025 prototype (hub, runner, scripts, compose, legacy docs). Read-only reference.
docs/       Review, prototype architecture map, reference schema, ADRs, bench results.
PLAN.md     Rebuild milestones.
```

**Engine contracts to preserve** (violating these reintroduces v0's failure mode):
- Batch lifetime: a batch from `Source.Next` is valid only until the next `Next`/`Close`; retaining data across batches requires `record.CopyValue` into your own batch.
- No `map[string]interface{}` on any hot path; build values via `record.Builder` into a batch.
- Operators mutate the flowing batch in place (they share its allocators); blocking operators (aggregate) account state via `mem.Governor` and spill to `spill.Store` when `TryReserve` fails.
- Paths (`record.ParsePath`) compile once at pipeline build, never per record.
- **An error never quotes the value it rejected** (`engine/record/parseerr.go`, TC-036): name the field, row, column and wanted kind. Engine errors reach the hub's durable `tasks.error` via the runner's report, and the hub holds no payload (ADR-0016). Same rule for connector errors — status yes, response body no. The value belongs in the ADR-0014 sampler. Gate: `engine/payloadtest`.
- Connector actions mirror the same contracts (`sdk.SourceAction`/`SinkAction`); the spawn contract is two env vars (`SHIFT_CONNECTOR_SOCKET`, `SHIFT_CONNECTOR_TOKEN`) and every RPC carries the token. The child's environment is an **allowlist**, never `os.Environ()` (`sdk/host/env.go`): signing says who published a connector, not what it may read, so the runner's `SHIFT_HUB_*` credentials never cross. Pass a value deliberately via `host.LaunchOptions.Env`; deployments open ambient cloud identity with `SHIFT_CONNECTOR_ENV_ALLOW` (non-`SHIFT_` names only). Dependency direction: connectors → sdk → engine; engine stays stdlib-only. The hub imports `pkg/{flowdoc,consign,httpsec,shiftlog}` and **no engine package in non-test code** — path validation reaches `engine/record` transitively through `flowdoc`, and `engine` sits in `hub/go.mod` only because one `leaktest` `TestMain` uses it. Its vetted third-party set is `pgx/v5`, `go-oidc/v3`, `go-jose/v4`, `robfig/cron/v3`, `prometheus/client_golang`, four `go.opentelemetry.io/otel` modules, `golang.org/x/oauth2` and `golang.org/x/time`. Nothing else, and never `stream`/`sdk` or payload data.
- Hub tasks are at-least-once: any sink with side effects must honor the injected `idempotency_key` (stable across re-dispatched attempts). Results from a runner whose lease expired are rejected (409) — never "fix" that by loosening the `leased_by` check.

## Lessons already paid for (don't relearn)

- Go native `plugin` connectors: exact toolchain/dep/flag match required, Linux/macOS only, unloadable never — unusable for an ecosystem.
- A "distributed" queue backed by per-runner private SQLite coordinates nothing; scheduled-flow dedup must live in a genuinely shared medium.
- Kafka as a spoke dependency contradicts the lightweight self-hosted runner story.
- Buffer-in/buffer-out connector interfaces (`Execute(input []byte) ([]byte, error)`) force whole-payload buffering platform-wide — the streaming contract must be designed **before** the connector SDK.
- WebSocket hubs: never mutate client maps or close send channels under `RLock`; always implement reconnect-after-drop, not just connect-retry.
