# 01 — Architecture

## The system in one paragraph

SHIFT is a hub-and-spoke iPaaS. The **hub** (M4) is an HA control plane —
identity, design studio, versioned flows, signed connector registry, and
the **durable task queue** — running as stateless Go services over HA
Postgres. **Runners** are stateless, disposable workers that lease tasks
from a hub, execute integration flows through the **streaming engine**, and
report results; a runner holds nothing durable, so killing one at any
moment loses nothing (ADR-0002). **Connectors** are standalone signed
binaries the runner spawns and streams record batches through over
gRPC/unix sockets (ADR-0001/0007). Data payloads never transit the hub —
it is on the dispatch path, not the data path.

There is a third application, and it is absent by default. Runners bind
privately in every deployment, so a deployment whose flows are all scheduled or
polled carries no inbound surface at all. One that needs inbound HTTP runs the
optional **gateway** (`gatewayd`, ADR-0038): the only publicly reachable
process, DMZ-deployable, holding no database connection, no KEK, no user
secrets and no durable payload. It terminates TLS, authenticates callers, and
hands each request to a runner that is already long-polling it. Nothing in the
DMZ ever initiates a connection inward, and no runner polling means a 503 —
never a queue. See [09-gateway.md](09-gateway.md).

## Modules and dependency direction

```
connectors ──▶ sdk ──▶ engine        (engine is stdlib-only, always)
runner ─────▶ sdk ──▶ engine
runner ─────▶ pkg/flowdoc ──▶ engine/record   (document model + validation)
hub ────────▶ pkg/flowdoc ──▶ engine/record   (validates at deploy; never touches payloads)
gateway ────▶ nothing                         (stdlib only, no shift module — ADR-0038)
pkg: shared primitives — buildinfo, flowdoc, consign, shiftlog, httpsec, boomi
     (+ cmd/shift-boomi-analyze). Imports engine/record + engine/schema only.
     Resist growing it.
```

`gateway/go.mod` has no `require` block at all, and `depguard` keeps it that
way. That is a security property rather than a style choice: the gateway is the
one box that sits in a DMZ, so it carries its own copy of `shiftlog` and
`leaktest` instead of importing them (a conformance test in `pkg/shiftlog`
holds the two log schemas to one shape).

One Go workspace (`go.work`), one module per top-level directory. Modules
reference each other with `replace ../x` directives so each also builds
standalone. Toolchain is pinned in `go.work` (currently go1.26.5 — bumped
whenever govulncheck flags a reachable stdlib CVE).

| Module | What it is | Key packages |
|---|---|---|
| `engine` | Streaming data plane. No network, no DB, no third-party deps. | `record`, `stream`, `format/*`, `spill`, `mem`, `cmd/shift-bench` |
| `sdk` | Both sides of the connector protocol. | root (author side), `host` (runner side), `sdktest`, `connectorpb` (generated) |
| `connectors` | Connector binaries. | `cmd/shift-connector-*`, `cmd/shift-bench-remote` |
| `runner` | The spoke: executes flows, exposes the dashboard/API, leases from the hub, polls gateways for inbound work. | `cmd/runnerd`, `internal/*` (incl. `hubclient`, `leaseloop`, `gwclient`, `service`, `connpool`) |
| `hub` | Control plane: durable queue, flow versions, runner identity, OIDC + tenancy, envelope secrets, signed connector registry, HA scheduler, studio. Never payload. | `cmd/hubd`, `cmd/shift-bootstrap`, and 14 `internal/*` packages — `store`, `api`, `oidcauth`, `perm`, `kek`, `secrets`, `scheduler`, `connpolicy`, `pki`, `gwsync`, `gwpush`, `ratelimit`, `telemetry`, `pgtest` |
| `gateway` | The optional DMZ front door (ADR-0038). Stdlib-only; no DB, no KEK, no secrets, no queue. No runner polling ⇒ 503. | `cmd/gatewayd`, `internal/{config,runners,ingress,adopt,identity,leaktest}` |
| `proto` | gRPC contracts (not a Go module; generated code is committed). | `connector/v1` |

## How an execution flows (local intake; hub lease intake is identical below the top arrow)

```mermaid
sequenceDiagram
    participant A as Admin/API client
    participant R as runnerd
    participant G as governor
    participant CP as connector pool
    participant C as connector proc
    A->>R: POST /api/flows/execute (flow document)
    R->>G: admit(task cost)?
    G-->>R: reserved (or task waits for capacity)
    R->>CP: process("gen"), process("http")
    CP->>C: spawn once, handshake, reuse thereafter
    R->>R: compile flow → engine pipeline
    C-->>R: Pull stream (source batches)
    R->>R: ops (filter/project/coerce/flatten/aggregate)
    R->>C: Push stream (sink batches)
    C-->>R: PushSummary (confirmed records)
    R->>G: release
    A->>R: GET /api/tasks/{id} (per-op stats, timings)
```

With a hub configured (`runnerd -hub …`), a second intake runs alongside:
the lease loop (`runner/internal/leaseloop`) long-polls the hub's Postgres
queue (`FOR UPDATE SKIP LOCKED` + heartbeat leases, ADR-0009), submits
each leased task to the **same task service**, heartbeats while it runs,
and reports the terminal state. Claiming is capacity-gated by the memory
governor, so backlog queues at the hub where any runner can take it
(ADR-0005/0008). Kill -9 a runner mid-flow and the lease expires, the hub
re-dispatches, and another runner completes it — proven by
`hub/e2e/crash_recovery_test.go`. See [06-hub.md](06-hub.md).

## Where state lives

| State | Where | Why |
|---|---|---|
| Flow definitions, task queue, attempt history, audit (durable) | Hub Postgres (`hub/internal/store`) | ADR-0002: runners are disposable |
| In-flight batch data | Runner memory (arena-backed batches) | bounded by watermark |
| Operator overflow (large aggregates etc.) | Runner scratch: single unlinked spill file | ADR-0003: never file sprawl; vanishes on exit |
| Recent task results on a runner | In-memory ring (dashboard convenience) | truth lives in the hub once it exists |
| Connector sockets/tokens | 0700 temp dir per process, unlinked | ADR-0007 |

## Performance doctrine (why it's fast — measured, not asserted)

- One record's memory is never proportional to payload size: streams of
  size-bounded batches, arena allocation, spill over watermark
  (`docs/bench-M1.md`: 1 GiB at 24 MiB RSS, 80× less memory than buffered).
- Process-boundary cost is one batch frame encode/decode, not per-record
  proto (`docs/bench-M2.md`: 1.32× overhead with subprocess source+sink).
- Concurrency is admission-controlled by real resource signals, never task
  caps (ADR-0005); every task is its own goroutine(s).
