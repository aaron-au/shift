# 09 — The Inbound Gateway (`gateway/`)

The gateway is SHIFT's **third application** and the only publicly reachable
one (ADR-0038). It is **optional**: a deployment whose flows are all scheduled
or polled never runs it and carries zero inbound attack surface.

It exists because ADR-0016's original arrangement was backwards. Runners hosted
the public webhook surface — and the runner is the **highest-value target in
the system**, holding decrypted secrets in memory, live payload and connector
subprocesses, while the hub holds ciphertext and metadata. That model exposed
the valuable component to the internet once per runner, each needing DNS, a
certificate and a firewall rule.

## The one rule everything else follows

**Nothing in the DMZ ever initiates a connection inward.**

| Connection | Direction | Mechanism |
|---|---|---|
| Hub → gateway (configuration) | internal → DMZ | POST on change + reconcile |
| Runner → gateway (work) | internal → DMZ | long-poll |
| Gateway → anywhere internal | **none** | — |

A compromised gateway therefore has no path onward: it holds no credential
that opens one, because it has none to hold. A firewall review sees only
outbound-to-DMZ rules, which is the easy approval.

## Availability is whoever is listening

This is the part worth understanding before reading `internal/runners`.

Because runners long-poll the gateway, **the set of runners currently polling
IS the set of available runners.** There is no liveness table to keep fresh, no
capacity query on the request path, and no way to route to a dead backend — a
runner that died is a runner no longer holding a poll.

And because the runner's lease loop is already capacity-gated (ADR-0005), a
runner only polls when it can accept work. **Admission control and load
balancing fall out of the same fact** instead of being two mechanisms that can
drift apart. FIFO across parked runners spreads work without tracking load: a
busy runner is not polling, so the queue is self-balancing.

The subtle part is the unpark race. A request handed to a runner in the same
instant its poll times out must still reach it — losing it would leave the
caller waiting out the full delivery timeout for a runner that had already
gone. `Poll` re-checks its channel after unparking for exactly that window.

## The request path (`internal/ingress`)

```
route lookup → IP allowlist → required headers → bearer token
             → dispatch to a parked runner → stream the response back
```

Nothing is persisted. The request body streams to the runner and the response
streams back — no buffer, no spool, **no queue**. When no eligible runner is
available the answer is **503 with Retry-After**, never a wait: a gateway that
holds work is a gateway with durable state, and durable state in the DMZ is
what this component exists to avoid.

**Status reads live under the developer's own route.** `GET /orders/_status/{id}`
resolves to the `/orders` route and inherits its ENTIRE policy: token,
allowlist, required headers, principal. Authorisation is therefore structural: a
caller with access to `/orders` has no path on which to try a `/payroll` id.
It is GET-only regardless of the route's own method, and config validation
refuses any route that would shadow another's `_status` segment. An anonymous
route's status URL carries a per-task capability token in the query; the
gateway does not log it.

**Async is the default (ADR-0042).** A flow terminating at `@response` keeps
the caller's exchange open and returns the flow's output; anything else is
answered `202 Accepted` with a task id as soon as the request is verified, and
executes with the caller gone. The gateway does not know which mode it is
serving and must not — it hands over work and streams back whatever comes. Only
the *timing* of the delivery changes, which is why the exchange lifetime
collapses from "flow duration" to "validate and accept" without the gateway
gaining a single code path.

That matters for capacity: the `legacy-200ms` row in `docs/bench-gateway.md`
(232 req/s, because each request held an exchange for 200 ms) is bounded by the
backend only while the flow is synchronous.

**Requests are verified before they are accepted (ADR-0042 §4).** A flow may
declare an input schema on its `@webhook` source; the runner checks the request
against it and answers `400` with the offending field named, rather than `202`
followed by a dead letter. Validation runs on the RUNNER, never here: a schema
evaluator is a parser fed attacker-shaped input, and this is the box in the DMZ.

Three behaviours that are correctness, not polish:

- **A blocked caller gets the same 404 as an unknown path.** Distinguishable
  responses are free reconnaissance.
- **`X-Forwarded-For` is honoured ONLY from a configured trusted proxy.**
  Believing it from an arbitrary caller would let anyone claim any source
  address and walk through every IP allowlist — the allowlist would look
  enforced and be worthless. Honouring it from a real proxy is how the gateway
  runs behind an F5/ALB (ADR-0038 §6 `upstream-tls`).
- **The caller's `Authorization` header is consumed and not forwarded.** The
  gateway authenticates the caller; the runner has no business seeing the
  credential.

## Configuration is the hub's, entirely (`internal/config`)

A pushed `Config` carries four things and nothing else: a version, the routes,
the runner roster its selectors resolve against, and the CIDRs whose
`X-Forwarded-*` headers are believed. Each route carries its own policy —
flow, method, selector, bearer-token digest, principal, source CIDRs, required
headers, body cap. All of it lives only in memory. Configuration is swapped
atomically, so a request sees the whole old policy or the whole new one, never
a half-applied mix.

Certificate material does NOT ride in the push. It arrives once at adoption and
again at renewal, over `/identity`, which is a separate exchange for a separate
lifetime: a certificate expires on its own clock and a route changes when a
developer changes it. There is no rate-limit field anywhere in the model,
because rate limiting is not built (see below).

What may sit in a local file is **facts about this host**: listen addresses,
the `-state` directory holding the identity, log level. The moment a route or
an allowlist lands locally there are two sources of truth, and the failure mode
is serving stale policy instead of a clean 503.

An unconfigured gateway serves 503 and says so on health. That is the **correct
starting state**, not a fault — and the diagnostic that matters lives on the
hub (`last contact: never` against the gateway record), because a passive
component that is never dialled is otherwise silent.

## Boundaries are a build gate

The gateway is its own module and `depguard` denies `sdk`, `engine`, `hub`,
`runner` and `connectors`. It is stdlib-only, and that is a **security
property rather than a style preference**: this is the one component in a DMZ,
so what it can import decides what code — and eventually what credentials —
can end up there.

## High availability

Each gateway's poll registry is **its own, in memory**. A runner parked on
gateway 1 is invisible to gateway 2 — and that is deliberate, because the
alternative is shared state between DMZ hosts.

So **a runner polls every gateway eligible to send it work**, and the **hub
computes that list** — it already holds the gateway records and the runner
labels, which is both halves of the answer. A runner asks on
`GET /api/v1/gateways/sync` (runner realm) every 60 seconds and starts or stops
a poll group per gateway, so adding a gateway or relabelling a runner takes
effect without touching the fleet.

`store.GatewaysForRunner` filters on two things, and each one is an answer to
"why would polling that gateway be wrong?":

- **Not adopted yet** — it has no runner CA, so it cannot verify the
  certificate the runner would present, and the runner cannot verify it back.
- **No route this runner could serve** — `labels @> selector` is JSONB
  containment, which is exactly the subset match the gateway applies to the
  roster. The address list and the placement decision therefore cannot disagree
  about what "matches" means.

Two rules on the runner side, both about not letting the control plane take the
data plane down with it: a **failed** discovery pass keeps the current set (an
unreachable hub says nothing about which gateways exist), and an address given
locally with `-gateways` is added to the hub's list and never withdrawn by it.

Size a deployment from the per-gateway poll count, which is
runners × `-gateway-polls`. **That flag (`SHIFT_GATEWAY_POLLS`) defaults to
16**, so 100 runners across 5 gateways is **1,600 parked connections per
gateway** (~8 KB of goroutine stack each, so ~13 MB) and **~53 poll
requests/sec per gateway** at a 30-second window. An idle poll costs a
goroutine stack and a socket and nothing else, which is why the default is
generous: the flag bounds how many inbound requests one gateway can have in
flight against one runner, and the resource governor remains the real ceiling.

**Runners must address each gateway individually, never a load-balancer VIP.**
A multi-gateway deployment will have an LB in front for *inbound* traffic, but
a poll parked on gateway 3 is only usable by gateway 3 — connecting through the
VIP would strand most of the fleet behind whichever backend the balancer picked.

A runner parked on several gateways can be handed several tasks at once, since
capacity is checked when it decides to poll rather than when work lands. Every
poll is an independent goroutine and accepting work cancels none of its
siblings: the one that got work stops polling while it serves and re-parks
afterwards, and the rest keep polling. What holds the line is the governor
check each one runs *before* it parks again. A full runner stops re-parking,
retrying every 250ms until there is headroom, so the excess becomes a clean 503
another runner can answer instead of a request queued behind admission here.
Work that is already accepted goes through `Service`, so it waits on the
existing ADR-0005 admission, the same path hub-leased tasks take.

## Identity: strip, then stamp

The gateway authenticates the caller so the runner does not have to, and it
passes on **who called** rather than **the credential**. That is what lets a
certificate-authenticated caller work without the runner touching any PKI.

A statically coded set of headers — not configurable, not per-route:

```
X-Shift-Principal   who was authenticated
X-Shift-Route       the route that matched
X-Shift-Request-Id  correlates gateway, runner and hub records
X-Shift-Client-Ip   the caller, trusted-proxy aware
```

**Every inbound header matching `x-shift-*` (case-insensitive) is stripped
before stamping, unconditionally.** This is the whole property: if a caller
could send `X-Shift-Principal: admin` and have it survive, the gateway would
be an authentication bypass *with an audit trail that lies about it* — worse
than no identity propagation at all.

### A note on header case

The strip is case-insensitive because it has to be, and forcing lowercase
internally would be wrong. RFC 9110 makes HTTP/1.1 field names
**case-insensitive** with no preferred spelling; RFC 9113/9114 make them
**MUST-be-lowercase on the wire** for HTTP/2 and HTTP/3. Go satisfies both
already — `http.Header` keys are canonical MIME form and the h2 transport
lowercases when it serialises — so a hand-lowercased map key would simply be
invisible to `Get`, which canonicalises what it looks up.

Everything therefore canonicalises **before** comparing, and stores under the
canonical key. One comparison covers `x-shift-principal`,
`X-SHIFT-PRINCIPAL` and every other spelling a caller might try.

## Placement: label selectors, not a group name

A route names the runners eligible to serve it by **label set**
(`{environment: production, workload: api}`), and a parked runner matches when
its own labels are a **superset**. A single group string cannot express "any
production API runner", which is the shape real fleets have.

The empty selector matches any runner — right for a single-group deployment,
and a trap in a mixed fleet, so the hub is expected to be explicit.

Matching is a linear scan of parked runners, deliberately. A selector matches
label *sets* rather than a name, so there is no key to bucket by, and parked
runners number in the hundreds: an index over every distinct label set would
cost more to maintain than the scan saves.

## The two listeners

| Listener | Faces | Carries |
|---|---|---|
| `-public` (`:8443`) | the internet | caller requests |
| `-control` (`127.0.0.1:8444`) | the internal network only | runner poll/deliver, hub adoption and config push |

**The control listener is the runner-impersonation surface.** A caller who
reaches `/poll` can park a fake runner: it is handed real inbound payloads, and
it can deliver forged responses to real callers. Interception and response
forgery, from one open port.

**Mutual TLS guards it, and it is built** (ADR-0038 §6a, ADR-0049). Three
parts:

1. **The runner proves itself to the gateway.** Its client certificate is what
   `WithLabels` resolves the roster by, so placement is keyed to an identity
   the peer proved rather than to a name its poll claimed. The roster is wired
   only on the mTLS path, because without a certificate there is no identity to
   key it by.
2. **The gateway proves itself to the runner.** The runner pins each gateway's
   hub-assigned id, taken from the same discovery answer that gave it the
   address, and checks the leaf certificate's common name against it on top of
   a chain check to the control-plane roots. That check hangs off
   `VerifyConnection`, not `VerifyPeerCertificate`, because the latter is
   skipped on a resumed session and a peer holding a session ticket would walk
   straight past the pin. An address the operator gave locally with `-gateways`
   was never named by the hub, so it falls back to standard DNS-and-SAN
   verification, a different assertion rather than a weaker one. What neither
   path allows is accepting a peer on chain validity alone: every runner in the
   fleet holds a certificate from that same CA, so chain-only would let one
   compromised runner stand up a listener and be handed inbound payload to
   answer.
3. **A fail-closed start-up rule.** gatewayd REFUSES TO START when the control
   listener is non-loopback and it holds no mTLS identity, from either `-state`
   adoption or the deprecated `-identity` bundle. Refused rather than warned: a
   warning is something a deployment scrolls past, and the failure mode here is
   silent payload interception.

**`SHIFT_GATEWAY_CONTROL_TOKEN` is no longer accepted off-host.** The start-up
gate names it when it is set, and says so. A shared secret cannot say WHICH
runner is calling, so nothing can be attributed or revoked per runner, and it
tells a polling runner nothing about whether the gateway answering is real. It
survives only as a loopback affordance for development and single-box runs,
where nothing off-host can reach the port at all: set it and poll/deliver
require the bearer (SHA-256 at rest, constant-time compare, sent by the runner
as `SHIFT_GATEWAY_TOKEN`); leave it unset on loopback and they are open.

The reason for removing it rather than deprecating it is the deployment that
stands up on the token, works, and is never adopted. The mTLS path is then in
the binary, never exercised, and everyone believes it is on.

Eight routes share the control mux. Three are the runner's, and five are the
hub's:

```
POST /api/v1/gw/poll          park until work arrives (long-poll)  [runner]
POST /api/v1/gw/deliver/{id}  hand the response back               [runner]
GET  /healthz                 configured?, config version, parked runners

POST /pair                    verify the hub's proof over the       [unadopted]
                              install token, answer with this
                              gateway's anchor fingerprint,
                              certificate request and its own proof
POST /adopt                   install both control CAs and the      [unadopted]
                              first issued certificate
GET  /csr                     return a certificate request for this [hub cert]
                              gateway's key, plus its fingerprint
POST /identity                install the certificate the hub       [hub cert]
                              issued for that request; also the
                              renewal path
POST /config                  apply a pushed configuration whole,   [hub cert]
                              or reject it with 422
```

`/pair` and `/adopt` answer only while the gateway is unadopted and are gone
afterwards, because leaving them open would keep offering adoption for a
gateway that already has an owner. `/pair` returns one opaque 403 for a wrong
token, a missing token and an already-adopted gateway alike, so probing the
port distinguishes nothing. The other three require an adopted gateway and a
verified hub certificate.

`/identity` is the reason a lapsed certificate is recoverable rather than
fatal: the gateway kept the gateway CA from adoption, so it can still verify
the hub's client certificate while serving only its anchor, and the hub
verifies the gateway by the key it pinned. Neither side needs the install
token, which is why the token can be burned at adoption.

One inbound request becomes **two** runner-side calls rather than one duplex
connection. That costs an extra round trip on the deliver — sub-millisecond on
a LAN — and buys plain HTTP semantics: no framing protocol, no half-open state,
and a poll abandoned by simply letting the request time out.

The poll response carries the work as a normal HTTP message: metadata in
`X-Shift-Flow` / `X-Shift-Request-Id` / `X-Shift-Method` / `X-Shift-Path`, the
caller's own headers re-emitted under `X-Shift-Fwd-`, and the caller's body as
the response body. The prefix exists because the two share a namespace —
`Content-Type` would otherwise mean two different things.

Coming back, `X-Shift-Status` carries the runner's intended status and the body
streams through. Response headers are an **allowlist**, not a strip-list: the
runner is inside the trust boundary, but its answer goes to the public
internet, and "everything minus what we remembered to remove" is the shape that
leaks an internal header the day someone adds one.

**Measured** (`docs/bench-gateway.md`): platform overhead **0.22 ms p50 /
0.71 ms p99** — the single-caller `instant` row, which is the honest figure
because there is no sleep to subtract and nothing to mis-estimate. Throughput
on one gateway at 64 concurrent callers is **20,066 req/s over HTTP/2**
(27,130 over HTTP/1.1; h2 costs ~0.7 ms p50 here, reproduced across three
runs), with **zero transport errors**. Against a simulated 20 ms REST backend
the platform adds **0.56 ms** at load, and that row records 42 × 503 — the
gateway shedding when no runner was parked, which is the design working, not a
failure.

Read the throughput figure as gateway **dispatch**, not as work done: it
measures the hop, not an execution. The number to quote for executions is
**~9,300/sec on a single runner** — still 93× the 100 tps that already counts
as a very large integration deployment.

The benchmark models connectors as service-time *distributions* with jitter and
a 1–3% spike arm, because a zero-latency stub measures Go's scheduler rather
than this system.

## Configuration: the hub is the source of truth

`store.BuildGatewayConfig` derives a gateway's whole document from live state on
every pass — routes scoped to it or to all gateways, the runner roster its
selectors resolve against, and its own proxy trust — and `hubd` hands that to
`gwsync` as `ConfigFor`. It is pushed WHOLE and swapped atomically: a
half-applied policy is worse than a stale one.

Routes are a hub resource (`gateway_routes`), not a flow-document field: a
caller's bearer token, source allowlist and body cap are ingress policy and have
nothing to do with what a flow does with a record. Putting them in the flow
would mean editing a flow to rotate a credential.

Every edit funnels through one of two call sites in `hub/internal/api/routes.go`,
and both raise the configuration generation. A change that landed without
bumping would leave gateways serving policy the hub no longer believes in, and
the drift the reconcile loop watches for is exactly that difference.

`gatewayConfigChanged` audits and bumps, and handles edits to the gateway
configuration itself. `rosterChanged` bumps only, for a change to the runner
fleet, and leaves auditing to its caller deliberately: the caller already
records the change under the right actor, so a runner registering is audited as
itself and an admin decommissioning one as the admin. It also swallows its own
error rather than failing the caller's operation, because the runner holds a
valid credential either way and the roster is re-derived from hub state on the
next pass.

The hub's document type is a MIRROR of `gateway/internal/config` — separate
modules, and the gateway's has no dependencies. Both sides parse
`testdata/gateway-config.golden.json`, the gateway's side with
`DisallowUnknownFields`, because a renamed field would otherwise vanish on
unmarshal with no error anywhere and the policy it carried would quietly stop
being applied.

## Not built yet

- **Hub-generated install material.** Registering each gateway and delivering
  its one-time install token is still done by hand (`deploy/k8s/README.md`
  stage 2). The hub holds every fact needed to emit that step — the gateway
  record, the token, the manifest around it — so this is a gap rather than a
  design; see the install-generator issue.
- **Retire the superseded paths.** `-state` (ADR-0049) now adopts, and the
  control listener switches posture with adoption: unadopted it serves the
  anchor certificate and asks for no client certificate; adopted it serves the
  hub-issued identity and requires one, verified against BOTH control CAs —
  the gateway CA for the hub, the runner CA for runners. Role is attributed by
  which CA signed the peer, never by the name it carries, because both are
  trusted here and a name check would let a runner named `hub` push routes.

  Adoption is a **pairing** (ADR-0049 §1a): the hub mints a one-time install
  token, the operator supplies it at deploy time, and the hub learns the
  gateway's key on the first dial rather than being told it in advance. Both
  proofs are HMACs bound to the fingerprint on the wire, so a TLS-terminating
  interceptor fails both checks. The token is burned at both ends on success.

  The hand-placed `-identity` bundle is deprecated and now unused:
  `deploy/k8s` runs the adoption path end to end, so nothing depends on it any
  more and it can go. `SHIFT_GATEWAY_CONTROL_TOKEN` is no longer accepted on a
  non-loopback control listener at all — a shared secret authenticates the
  caller to the gateway and tells a polling runner nothing about the gateway,
  which is the half of the problem that does not matter.

  What a runner verifies is the gateway's **hub-assigned id**, pinned per
  address from the same discovery answer that gave it the address. A hub-issued
  gateway certificate carries no subject alternative name — a DMZ box has no
  stable hostname at issue time — so hostname verification cannot apply, and
  chain validity alone would accept any holder of a control-plane certificate,
  which includes every other runner in the fleet.

  A gateway refuses a configuration **older** than the one it holds. The
  version is a monotonic generation; applying a push that lost a race would
  roll it back onto a stale roster, serving a runner the hub has since revoked.
- **Caller identity inside the flow.** The gateway stamps the principal and the
  runner receives it, but nothing yet binds it into the flow document — that
  needs the flow-variable model ADR-0031 leaves open. Until then the principal
  is logged, not addressable from a step.
- Streaming the caller's body straight through: the runner currently reads it
  fully, because the `@webhook` source binds a byte slice.
- Rate limiting (reuse ADR-0021's token bucket), HMAC provider signatures.
- **Pass-through proxy routes** (ADR-0040, drafted): fronting an internal API
  with no runner and no flow.
- `accept: "fast"` (ADR-0042 §6): today an accept that cannot be recorded is a
  503, which is the durable-by-default answer. The faster mode trades a status
  URL that may briefly 404 for edge availability when the hub is unreachable,
  and nobody has asked for it.
