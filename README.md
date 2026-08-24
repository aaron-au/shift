# SHIFT

[![ci](https://github.com/aaron-au/shift/actions/workflows/ci.yml/badge.svg)](https://github.com/aaron-au/shift/actions/workflows/ci.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/aaron-au/shift/main/badges/coverage.json)](https://github.com/aaron-au/shift/actions/workflows/ci.yml)

A hub-and-spoke Integration Platform as a Service (iPaaS) in Go, built for
**performance**: streaming, memory-efficient, disk-light transformations, where
the incumbents buffer and hit the disk.

Three binaries. `hubd` is the control plane. `runnerd` executes flows and is
disposable. `gatewayd` is an optional public front door for a DMZ. Connectors
are separate signed processes the runner spawns and streams through.

## Status

**Pre-release. No tagged version exists.** `main` is the only branch that gets
fixes.

The platform is functional end to end. `make up` brings up Postgres, an OIDC
provider, a TLS hub with a studio, and a runner that will only execute
registry-signed connectors; a seeded scheduled flow fires and completes within a
minute. Milestones M0 through M7 are closed with their exit criteria met and
proven by tests ([PLAN.md](PLAN.md)). Twelve connectors ship. Coverage is 87.2%
overall against a per-package floor gate.

Authorization landed on 2026-08-23. The hub no longer admits an identity just
because your IdP signed its token, and a runner credential no longer resolves
the whole tenant's secrets
([ADR-0054](docs/adr/0054-hub-authorization.md),
[ADR-0055](docs/adr/0055-task-scoped-secret-capability.md)). Plenty is still
missing, starting with a release process and a connector sandbox. Read
[what is not safe for production](#what-is-not-safe-for-production) before
pointing this at anything real. That section is the honest one, and it is not
short.

## Shape and trust boundaries

Two planes, and the split is the whole security argument. The **control plane**
carries metadata only: leases, config, execution reports. The **data plane**
carries payload and never touches the hub
([ADR-0016](docs/adr/0016-trigger-ingress-architecture.md)).

```
                    internet
                       |
              (public, and optional)
                       |
        +--------------v--------------+   DMZ
        |          gatewayd           |   no DB, no KEK, no secrets,
        +----^-------------------^----+   no durable payload
             |                   |
     runners long-poll      hub pushes config
             |                   |
   +---------+------+   +--------+--------+   internal network
   |    runnerd     |   |      hubd       |
   |  (private in   +--->  control plane  +---> Postgres
   |   every        |   |  metadata only  |
   |   topology)    |   +-----------------+
   +--------+-------+
            | gRPC over a unix socket, 0700, per-process token
   +--------v-------+
   |   connector    |   separate OS process, allowlisted environment
   +--------+-------+
            |
      customer systems      <-- payload lives on this side only
```

**Runners bind privately in every deployment.** The gateway is the only
component meant to be publicly reachable, and it is optional
([ADR-0038](docs/adr/0038-inbound-gateway.md)). A deployment whose flows are all
scheduled or polled runs no gateway and has **zero inbound attack surface**.

Nothing in the DMZ ever initiates a connection inward. The hub pushes
configuration to the gateway; runners long-poll it for work. The gateway holds
no roster and no certificate of its own. `deploy/k8s/10-netpol.yaml` runs it
under a NetworkPolicy with `egress: []`, deny-all including DNS, and it still
serves traffic end to end.

| Topology | Inbound listener | When |
|---|---|---|
| Pull-only | none | Scheduled and polled flows. The default, and the safest |
| Gateway in a DMZ | `gatewayd` only | Webhooks, request-reply, anything caller-initiated |
| Local hub | none required | "Offline" means a hub next to the runner. Same images |

Detail: [docs/dev/01-architecture.md](docs/dev/01-architecture.md),
[docs/dev/09-gateway.md](docs/dev/09-gateway.md), and
`docs/deployment-topology.html`, which is the operator's one-page
channel-and-firewall reference.

## What is implemented

Everything in this section is in the tree and exercised by tests.

**Streaming engine** (`engine/`, stdlib-only). Hierarchical typed records in
arena-backed batches, zero-allocation in steady state. Pull pipelines with
project, filter, coerce, flatten and a spillable aggregate. Formats: NDJSON
(hand-rolled tokenizer, differentially tested against `encoding/json`), a JSON
array/object/value-stream reader, CSV, XML with a writer that is the reader's
exact inverse, EDI (X12 and EDIFACT, structural, read-only), and fixed-width.
Exact decimal and temporal value kinds with 128-bit compare and sum. Spill is a
single unlinked scratch file, never file sprawl.

**Flow model v3, an executable DAG**
([ADR-0029](docs/adr/0029-flow-model-v3-dag.md)). `tee` for fan-out, `router`
for ordered-predicate switching, `merge` for fan-in with a grace-hash `join`
that spills above the watermark. Typed outcome edges (`onSuccess`, `onComplete`,
`onFailure`) route a step failure to a dead-letter handler with a payload-free,
secret-redacted error record. Linear flows are the degenerate single-chain DAG
and run unchanged.

**Record verification** ([ADR-0053](docs/adr/0053-record-verification.md)). A
`verify` node is a two-arm router whose predicate is a JSON Schema compiled at
publish time. The `invalid` arm is mandatory, because having nowhere to put
rejects means losing them quietly. Rejects take an ordinary edge to a sink the
author owns. Counts reach the hub keyed by field path and rule, never values.

**Hub** (`hub/`). Postgres store with embedded advisory-locked migrations, a
`FOR UPDATE SKIP LOCKED` task queue with leases and attempt history, generic
OIDC authentication, per-account tenancy, envelope-encrypted secrets resolved by
the runner at execution time so plaintext never enters the queue, a signed
connector registry, an HA scheduler that fires exactly once per tick under
contention, audit log, Prometheus metrics, usage metering, rate limiting, and an
embedded studio.

**Hub authorization** ([ADR-0054](docs/adr/0054-hub-authorization.md)). A
verified identity gets in only if an `identity_grants` row matches its subject,
its verified email or an IdP group. Nothing matches means no access and no user
row, so a broadly scoped IdP is not a signup form. Each route requires one
permission from `hub/internal/perm` rather than a role, which is how
`flows:write` stops being `flows:publish`.

**Task-scoped secret capability**
([ADR-0055](docs/adr/0055-task-scoped-secret-capability.md)). Leasing a task
mints a grant in the same transaction, covering that task's references and the
ones its connections fold in. The grant names the runner, spends once, and dies
with the lease. Executions that skip the queue declare an intent first, which
the hub authorizes against a published version it picks itself.

**Studio.** A canvas flow builder in a windowed shell, vanilla JS with no build
step. Config forms are generated from connector-declared JSON Schemas that
travel inside the signed manifest, so the builder needs no runner online
([ADR-0018](docs/adr/0018-connector-config-schema-discovery.md),
[ADR-0019](docs/adr/0019-studio-builder-windowed-shell.md)).

**Runner** (`runner/`). Compiles flow documents onto engine pipelines, pools
connector subprocesses, and admits work on real resource signals rather than a
task-count cap ([ADR-0005](docs/adr/0005-resource-governed-concurrency.md)).
Three intakes: hub leases, gateway long-poll, and a local API. Synchronous
request-reply through the built-in `@response` sink. Runner-to-hub mutual TLS
([ADR-0044](docs/adr/0044-runner-hub-mutual-tls.md)).

**Gateway** (`gateway/`). Stdlib-only by a `depguard` rule, which is a security
property rather than a style preference: this is the one box that goes in a DMZ.
TLS termination, caller auth, IP allowlists, required headers, size caps, rate
limiting, label-selector placement onto a parked runner. It strips any
client-supplied identity and stamps its own. No runner parked means 503, never a
queue.

**Connectors** (12). `http`, `sftp`, `ftp`, `fs`, `s3`, `azureblob`, `db`
(PostgreSQL), `redis`, `amqp`, `smtp`, `soap`, and `gen` for benchmarks. One
canvas node per connector with a verb dropdown; the node's source or sink role
follows the action's declared direction
([ADR-0024](docs/adr/0024-connector-operation-model.md)).

**Signed artifact supply chain**
([ADR-0011](docs/adr/0011-connector-registry-artifact-signing.md)). Ed25519
signatures over a canonical manifest. Publisher private keys never go
server-side. Runners verify fail-closed and re-hash on every use.

**Deployment.** A Docker Compose bundle (`make up`) and Kubernetes manifests
with namespace separation and the NetworkPolicies above.

### Proven, not asserted

Each of these has a test that fails if the property breaks:

- Payload never reaches the hub, **including on the failure path**
  (`hub/e2e/errorleak_test.go`, plus the `engine/payloadtest` gate, which fails
  any test whose error quotes its own input).
- Secrets are never at rest in plaintext (`hub/e2e/secrets_test.go`).
- Unsigned connector artifacts are refused (`hub/e2e/signed_artifact_test.go`).
- `kill -9` on a runner mid-flow loses no work: real processes, real Postgres,
  the task completes on a second runner (`hub/e2e/crash_recovery_test.go`).
- A schedule fires exactly once per tick under contention
  (`hub/e2e/schedule_test.go`).
- A connector subprocess cannot read the runner's `SHIFT_HUB_*` environment
  (`sdk/host/env_test.go`).

The register, one row per ADR invariant with the test that would catch it, is
[docs/assurance/test-conformance.md](docs/assurance/test-conformance.md).

## Measured performance

Numbers with the document and the conditions attached. Reproduce them; the
generators are deterministic.

| What | Measured | Conditions |
|---|---|---|
| 1 GiB NDJSON transform | **14.05 MiB peak RSS**, 5.4 s, zero spill, **0.00 allocs/record** | Apple M4 Max, single pipeline, [docs/bench-M1.md](docs/bench-M1.md) |
| 10 GiB, same transform | **14.12 MiB peak RSS** | Identical RSS at 10x the input. Memory is a function of the watermark, not of throughput |
| Streaming vs a buffered `map[string]any` baseline | **131x less memory** (14.09 MiB against 1.85 GiB), 2.1x faster, 0.00 against 55.0 allocs/record | 256 MiB input, same workload implemented both ways |
| Connector subprocess overhead | **1.32x** in-process wall time | Source *and* sink in a spawned process over gRPC/UDS, [docs/bench-M2.md](docs/bench-M2.md) |
| Gateway added latency | **0.22 ms p50, 0.71 ms p99** | Single caller, mutual TLS, `instant` stub backend, [docs/bench-gateway.md](docs/bench-gateway.md) |
| One gateway, dispatch throughput | 20,066 req/s over HTTP/2, 27,130 over HTTP/1.1 | Stub runners doing no work. Machinery, not executions |
| One real runner, end to end | **~9,300 executions/sec** | `gatewayd` + `runnerd` + engine + a `@webhook` to `@response` flow, all sharing one 14-core host |

Two caveats the benchmark documents make, repeated here so nobody quotes the
wrong number. The 20,066 req/s figure is dispatch machinery against stubs, not
integration throughput; ~9,300 executions/sec is the real one. And the gateway
benchmark records 503s under sustained overload, which is the design working
(it sheds rather than queues) rather than a clean sweep.

The engine rows moved on 2026-08-24, all in the engine's favour, because the
bench harness had been synthesising its input with `fmt.Appendf` inside the
read stage's timed region and billing the engine for it. Every earlier figure
here charged the engine 22% of the CPU and all of the allocations that the
harness spent making up data.

## Experimental or in progress

| Item | State |
|---|---|
| Gateway adoption and hub config push | The code is in the tree (`hub/internal/gwsync`, `hub/internal/gwpush`, `gateway/internal/adopt`) and runs in `deploy/k8s`. [ADR-0049](docs/adr/0049-gateway-adoption.md) still reads "build pending" and is stale. Hub-generated install material is genuinely not built: gateway records and install tokens are hand-copied |
| Connections, reusable connector configuration | [ADR-0034](docs/adr/0034-connections-reusable-connector-config.md) implemented apart from the studio picker |
| Authoring a `verify` node in the studio | The node itself runs end to end ([ADR-0053](docs/adr/0053-record-verification.md)), but the builder palette has no `verify`, so today the node is written into the flow document by hand. It wants a schema editor and a "seed from this connector's declared schema" action |
| Flow error model | [ADR-0031](docs/adr/0031-flow-error-model.md), partially implemented |
| Execution observability | [ADR-0039](docs/adr/0039-execution-observability.md), partially implemented |
| Studio visual polish: light theme, window snapping, help text | Deliberately deferred. The studio is dark-only |

## Deferred: designed, not built

Each has an ADR carrying the reasoning, so picking one up is a clean start
rather than a rediscovery.

- **Tier 2 `python` code steps**, out of process, wheels-only, signed bundles
  ([ADR-0017](docs/adr/0017-custom-code-steps.md)). `subflow` is reserved and
  rejected on sight.
- **Gateway proxy routes**
  ([ADR-0040](docs/adr/0040-gateway-proxy-routes.md)), drafted, neither variant
  implemented.
- **Runner groups and placement**
  ([ADR-0030](docs/adr/0030-runner-groups-placement.md)).
- **Application connector framework** and **connector introspection**
  ([ADR-0027](docs/adr/0027-application-connector-framework.md),
  [ADR-0025](docs/adr/0025-connector-introspection.md)).
- **On-prem and command connectors**
  ([ADR-0028](docs/adr/0028-onprem-and-command-connectors.md)), whose §4 is the
  closest thing in the repo to a per-component threat model.
- **Chunked bulk loads** ([ADR-0036](docs/adr/0036-chunked-bulk-loads.md)) and
  **replay and resume** ([ADR-0037](docs/adr/0037-replay-and-resume.md)).
- **Licensing as a hub-held concurrency budget**
  ([ADR-0033](docs/adr/0033-licensing-concurrency-budget.md)).
- **Custom CA trust as configuration**
  ([ADR-0045](docs/adr/0045-trust-is-configuration-not-machine-state.md)), and
  the vault-as-store half of
  [ADR-0026](docs/adr/0026-external-secret-store.md). KMS KEK providers are
  designed; only local KEK files are wired.
- **OTLP tracing**
  ([ADR-0020](docs/adr/0020-observability-otel-prometheus.md)). Metrics shipped;
  tracing was judged not yet worth the request-path instrumentation.
- **Boomi process import**
  ([ADR-0032](docs/adr/0032-process-import-boomi.md)). The export analyzer
  shipped; the importer did not.
- **Semantic EDI**: envelope grouping and transaction-set validation. The
  segment stream is there to build on.

## What is not safe for production

Read this before deploying. The full version, with assets, adversaries and a gap
table, is [docs/security/threat-model.md](docs/security/threat-model.md).

**Anyone who can deploy a flow can read any secret in the account.** A
`developer` holds `flows:write` and `exec:run`, and the queue accepts an
explicit draft version for smoke-testing, so that role can write a flow naming
any secret, run it, and send the value to a destination of its choosing. The
runner-side capability does not help here, because the hub genuinely did assign
that work. Grant `flows:write` to people you would trust with the secrets in
that account.

**`starlark` code steps bound blast radius, not authority.** They are off unless
you set `SHIFT_ALLOW_CODE_STEPS=1`. The sandbox is real (fuel-metered, no I/O,
no `load()`, deterministic), but who may author one is a `flows:write` question,
and the sandbox still assumes the author is not trusted.

**Granting `SHIFT_ALLOW_LOCAL_EGRESS` re-opens the internal network** to every
flow in the deployment: loopback services, the pod network, the Kubernetes API,
cloud metadata. It exists because a self-hosted runner legitimately needs it.
It is deliberately an operator's decision and not a flow author's, which is the
whole change, but the reach it grants is the same reach the guard was refusing.

**The first administrator is a token.** `SHIFT_HUB_BOOTSTRAP_ADMIN` writes the
first grant and then does nothing on every later boot, so it is safe to leave in
a manifest. `SHIFT_HUB_ADMIN_TOKEN` is not: it is a full administrator for as
long as it is set, whatever the grants say. Unset it once OIDC login works. The
hub warns at startup when it finds the break-glass token and OIDC both
configured.

**The runner control API is unauthenticated when `SHIFT_RUNNER_USERS` is
unset**, and that is now confined to loopback. `runnerd` refuses to start on any
other address without a user list, so the surface cannot be both open and
reachable. On loopback it is still open to anything sharing the host, including
another container on the same network namespace.

**`deploy/compose.yml` and `deploy/k8s/` are demos, not deployments.** They ship
hard-coded dev credentials: `SHIFT_HUB_ADMIN_TOKEN=bundle-admin-token-dev-only`,
`POSTGRES_PASSWORD=shift-dev-only`, a Dex client secret, and a static login of
`admin@example.com` / `password`. Every one is labelled in-file. A real
deployment templates its own, supplies them as Secrets, and unsets the
break-glass admin token once OIDC login is verified.

**There is no release process.** No release workflow exists; releases are a
hand-run checklist in
[docs/dev/08-release-ops.md](docs/dev/08-release-ops.md).
`.github/workflows/supply-chain.yml` says in its own header that it is a stub,
not wired into the merge gate and dispatch-only. There is no SBOM and no
container image signing. Connector *artifacts* are signed and verified
fail-closed; the images that run them are not.

**Connectors have no sandbox** beyond process separation and the environment
allowlist. A signature proves who published a binary, not what it does. Treat
the connector set as trusted code and pin it.

## Security defaults and their switches

Built from the code rather than from memory. "Default" means the behaviour with
the variable unset.

| Control | Default | Variable | What changing it costs |
|---|---|---|---|
| Connector signature verification | Registry artifacts are always Ed25519-verified fail-closed, **but an unsigned binary in a local directory is also accepted** | `SHIFT_REQUIRE_SIGNED=1` removes the local-directory path entirely | Left unset, any binary an operator drops in the connector directory runs unverified. Requires `-hub`. Only the literal `1` works; `true` silently does nothing |
| Code steps | Off, fail-closed | `SHIFT_ALLOW_CODE_STEPS=1` | Anyone holding `flows:write` can run Starlark on the runner. Sandboxed, but the sandbox assumes the author is not trusted |
| Runner control API auth | **Open**, and therefore loopback-only | `SHIFT_RUNNER_USERS="user:bcrypt-hash:role;..."`, roles `admin`, `operator`, `viewer` | Unset, anything sharing the host can execute flows. `runnerd` refuses to start on a non-loopback address until you set it |
| Connector environment | Allowlist. `SHIFT_` names are refused, so the runner's hub credentials never cross | `SHIFT_CONNECTOR_ENV_ALLOW=NAME,NAME` adds non-`SHIFT_` names | Widens what a connector reads from the runner's environment. Intended for ambient cloud identity (`AWS_ROLE_ARN`, `AZURE_CLIENT_ID`) |
| Filesystem access | The `fs` connector permits **nothing** and says so | `SHIFT_FS_ROOTS=/path:/path` | Each root is a jail. Setting it to `/` lets any flow author read or delete anything the runner's uid can reach |
| Internal egress from a connector | Refused. A document's `allow_local` is only a request | `SHIFT_ALLOW_LOCAL_EGRESS` on the runner, `1` or `true`, anything else fails closed | Every flow in the deployment can then reach loopback, the pod network, the Kubernetes API and cloud metadata. It also re-enables the three transport relaxations `allow_local` carries: `sftp` unverified host keys, `smtp` without STARTTLS, `ftp` credentials in plaintext |
| Break-glass admin | Disabled | `SHIFT_HUB_ADMIN_TOKEN`, 16 characters minimum, env only so it stays out of process listings | Grants full admin in the default account with no database user row. Unset it once OIDC works |
| Connector policy | Every connector allowed | `SHIFT_HUB_CONNECTOR_ALLOW` / `SHIFT_HUB_CONNECTOR_DENY` | Denied connectors are rejected at deploy with 422, hidden from list, 404 on resolve. A cloud hub should deny the dangerous ones |
| Runner-to-hub auth | `both`: an mTLS certificate is preferred, a bearer secret is accepted | `SHIFT_HUB_RUNNER_AUTH=mtls` refuses bearer entirely | `mtls` is stricter and needs a runner CA at startup. `bearer` ignores certificates |
| Publisher trust | The trusted key set is fetched from the hub | `SHIFT_TRUSTED_KEYS=<base64>,...` makes the pinned set **exclusive** | Pinning disables hub key refresh, so a rotated publisher key stops verifying until you update the pin |
| Secrets | Disabled unless a KEK is configured | `SHIFT_HUB_KEK_FILE`, plus `SHIFT_HUB_KEK_FILES_OLD` for rotation | Without it the secret endpoints are off. Only local-file KEKs are wired; KMS providers are designed, not built |
| Rate limiting | Off (`rps <= 0`) | `SHIFT_HUB_RL_ADMIN_RPS`, `_RUNNER_RPS`, `_PUBLIC_RPS`, `SHIFT_RUNNER_RL_WEBHOOK_RPS` | Per-process overload protection, not a global quota. Health and metrics endpoints stay exempt |
| Gateway control listener | Fails closed off-loopback without an adopted mTLS identity | `SHIFT_GATEWAY_CONTROL_TOKEN` adds a bearer check on a **loopback** bind only | Set it with a non-loopback `-control` and gatewayd exits. A shared secret cannot tell a runner that the gateway is real, and runner impersonation is payload interception |
| Hub TLS | Plaintext unless configured | `SHIFT_HUB_TLS_CERT`, `SHIFT_HUB_TLS_KEY` | Set them |

Two variables appear in ADRs but no code reads them: `SHIFT_ALLOW_INSECURE_TLS`
([ADR-0045](docs/adr/0045-trust-is-configuration-not-machine-state.md) §5) and
`SHIFT_HUB_KEK_PROVIDER`
([ADR-0026](docs/adr/0026-external-secret-store.md) §2). Do not plan around
them.

Reporting a vulnerability: [SECURITY.md](SECURITY.md).

## Try it

```bash
make up      # postgres + dex + certgen + hubd (TLS) + bootstrap + a runner
```

Open https://localhost:8400, accept the self-signed certificate, log in through
Dex as `admin@example.com` / `password`, and wait a minute. A seeded `demo` flow
on a `* * * * *` schedule fires and completes, executed through a
registry-signed connector with no local binaries in play. The walkthrough is in
[deploy/README.md](deploy/README.md); the Kubernetes DMZ version is in
`deploy/k8s/README.md`.

Those credentials are dev defaults. See the section above.

## Development

Requires Go 1.26+, plus the gate tools: `golangci-lint`, `govulncheck`,
`gitleaks`, `actionlint`. Install the **pinned** versions — the table in
[docs/dev/08-release-ops.md](docs/dev/08-release-ops.md) is the source of truth,
mirrored by the variables at the top of the `Makefile` and the `env:` block in
`.github/workflows/ci.yml`, so local and CI results agree.

```bash
make setup   # once per clone: enables the pre-push security gate
make build   # binaries into bin/
make test    # all modules, race detector always on
make check   # THE gate: fmt, vet, lint (incl. gosec/staticcheck), actionlint
             # + action-pin policy, govulncheck, gitleaks, race tests, coverage
             # — runs on every push and in CI
```

Also available: `make cover` (the per-package coverage gate), `make cover-bump`
(ratchet the floors after adding tests), `make fuzz` (mutation-fuzz the
untrusted-input parsers), `make bench`, `make bench-report`, `make images`,
`make notice`.

`make check` is identical locally, in the pre-push hook and in CI
([ADR-0006](docs/adr/0006-security-gates-every-push.md)). Before pushing, run
`golangci-lint cache clean && make check`: a stale lint cache can hide real
findings, and can also fabricate ones that do not exist.

Workspace layout: `go.work` spanning `engine/` (streaming core, no network
deps), `sdk/` (connector SDK), `connectors/`, `runner/`, `hub/`, `gateway/`
(stdlib-only, enforced), `pkg/` (shared primitives), with `proto/` (gRPC
contracts) and `deploy/` (compose profiles and Kubernetes manifests).
`depguard` enforces the module boundaries as a build gate: connectors depend on
the sdk, the sdk on the engine, and the hub and runner never import the sdk or
the engine's payload plane.

## Documentation

| Where | What |
|---|---|
| [docs/dev/](docs/dev/) | Internal developer docs. Start at `01-architecture.md`. Kept in lockstep with the code as a standing rule |
| [docs/adr/](docs/adr/) | Architecture Decision Records. Deviating requires a superseding ADR, never a silent fork |
| [PLAN.md](PLAN.md) | Milestones M0 to M7 with exit criteria and what was deliberately deferred |
| [CLAUDE.md](CLAUDE.md) | Doctrine and the agent guide |
| [docs/security/threat-model.md](docs/security/threat-model.md) | Assets, trust boundaries, adversaries, and the gap table |
| [SECURITY.md](SECURITY.md) | How to report a vulnerability |
| [docs/assurance/test-conformance.md](docs/assurance/test-conformance.md) | Per-invariant register: does a test exist that would fail if this broke |
| [docs/bench-M1.md](docs/bench-M1.md), [docs/bench-M2.md](docs/bench-M2.md), [docs/bench-gateway.md](docs/bench-gateway.md) | Measured numbers with reproduction commands |
| [docs/REVIEW-2026-07.md](docs/REVIEW-2026-07.md) | The 2025 prototype review that triggered this rebuild. `_archive/` holds the prototype, reference-only |

## License

Proprietary. See [LICENSE](LICENSE). Third-party attribution is in
[NOTICE](NOTICE), regenerated with `make notice`.
