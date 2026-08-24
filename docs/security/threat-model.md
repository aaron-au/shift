# SHIFT threat model

What this document is for: telling an operator what the design defends against,
what it does not, and which gaps are open right now. The parts that say "not
defended" are the parts worth reading. A threat model that only lists wins is
marketing.

Scope is the committed state of this repository. Where a fix is designed but
not built, the ADR is cited and the item stays in the gap list until the code
lands. Statuses are current as of 2026-08-24.

Related reading: [ADR-0016](../adr/0016-trigger-ingress-architecture.md) (the
two-plane split), [ADR-0038](../adr/0038-inbound-gateway.md) (the gateway),
[ADR-0010](../adr/0010-oidc-tenancy-envelope-secrets.md) (secrets),
[ADR-0011](../adr/0011-connector-registry-artifact-signing.md) (signing),
[ADR-0028 §4](../adr/0028-onprem-and-command-connectors.md) (the flow author as
adversary), [ADR-0052](../adr/0052-starlark-code-step.md) (code steps).

## 1. Assets

| Asset | Where it lives | Where it must never appear |
|---|---|---|
| Payload (customer records in flight) | Runner memory as arena-backed batches; connector subprocess memory; a single unlinked spill file on runner scratch; streamed through the gateway without buffering | The hub database, hub logs, task error strings, any log line |
| User secrets (credentials for customer systems) | Hub Postgres, envelope-encrypted: a per-secret DEK wrapped by a KEK | The task queue, a task read, any log, any payload |
| Runner credentials | Runner disk (`SHIFT_HUB_CRED_FILE`) as a bearer secret, or an mTLS client key; hub stores SHA-256 only | Any connector subprocess environment |
| Publisher signing keys (Ed25519 private) | The publisher's own machine, never uploaded | Anywhere server-side. The hub holds public keys only |
| Hub database | Flow documents, task queue and attempt history, users, audit log, connector artifacts, encrypted secrets | — |
| Break-glass admin token | Hub process environment only, never a flag | Process listings, logs |

The engine enforces the payload rule mechanically. An error names the field,
row, column and expected kind, never the value that failed
(`engine/record/parseerr.go`), and `engine/payloadtest` fails a test whose error
quotes its own input. That gate exists because the property was broken in
practice: commit 22539db found a card number reaching `direct_executions` in the
hub through a parse error on a failed run, after a passing test had already
proved the hub sees no payload when a run succeeds.

## 2. Trust boundaries

```
        internet
           |                        (public, optional)
    +------v-------+  DMZ
    |  gatewayd    |   no DB, no KEK, no secrets, no durable payload
    +--^--------^--+   deny-all egress: it can open nothing inward
       |        |
  long-poll   config push
       |        |
  +----+--+  +--+-----+   internal network
  | runnerd|  |  hubd  |
  +---+----+  +---+----+
      |           |
   UDS 0700   Postgres
      |
 +----v---------+
 | connector    |  separate OS process, allowlisted environment
 +----+---------+
      |
   customer systems
```

1. **Internet to gateway.** TLS termination, caller authentication, IP
   allowlists, required headers, size caps, rate limiting. The gateway is the
   only component in any topology that is meant to be publicly reachable, and it
   is optional: a deployment whose flows are all scheduled or polled never
   deploys one and has no inbound listener at all.
2. **Gateway to runner.** The runner dials outward and parks a long poll. The
   gateway never initiates inward, so a compromised gateway has no route to the
   internal network. `deploy/k8s/10-netpol.yaml` runs the gateway under a
   NetworkPolicy with `egress: []`, meaning deny all including DNS, and the
   bundle still serves traffic end to end. The control listener is mutual TLS
   and refuses to start off-loopback without an identity; a shared bearer secret
   is no longer accepted there, because runner impersonation is payload
   interception.
3. **Runner to hub.** HTTPS, with either an mTLS client certificate
   ([ADR-0044](../adr/0044-runner-hub-mutual-tls.md)) or a hashed bearer secret.
   Metadata only crosses this boundary. Results from a runner whose lease has
   expired are rejected with 409.
4. **Runner to connector.** gRPC over a unix socket in a 0700 directory, with a
   random per-process token on every RPC. The child's environment is an
   allowlist, never `os.Environ()` (`sdk/host/env.go`), and a name beginning
   `SHIFT_` is refused rather than passed, so the runner's hub credentials
   cannot cross into a connector.
5. **Connector to customer systems.** The connector holds resolved plaintext
   credentials for its own action for the life of the task.
6. **Flow author to runner.** A flow document is executable input. Whoever can
   deploy one chooses which connectors run, where they connect, and which
   secrets they name. This is the boundary the platform defends least well
   today, and section 4 says so in detail.

## 3. Adversaries and what the design does about them

### An untrusted flow author

Assume someone who can author and deploy a flow but should not own the
platform.

Defended: the `fs` connector refuses to operate at all unless the operator sets
`SHIFT_FS_ROOTS`, and every path is confined to those roots. Connectors that
open sockets evaluate an SSRF and network guard on the resolved IP after DNS,
so a rebinding trick does not get past it. `starlark` steps are off unless the
operator sets `SHIFT_ALLOW_CODE_STEPS=1`, and even then they are fuel-metered,
have no I/O, and cannot `load()` anything, so there is no dependency to poison.
A deployment can hide dangerous connectors entirely with
`SHIFT_HUB_CONNECTOR_ALLOW` / `_DENY`. And `allow_local` in a flow document is
now a request rather than a decision. Reaching the runner's own network takes
the deployment capability `SHIFT_ALLOW_LOCAL_EGRESS`, delivered through the
`sdk/host` environment allowlist. Three connectors had overloaded that one
boolean with a transport decision as well: `sftp` host-key verification, `smtp`
STARTTLS, `ftp` credentials over a plaintext control connection. Each now checks
the capability at the point of use as well as at config validation, deliberately
twice, so the dangerous half does not rest on one call site staying in the right
order (TC-046, TC-047).

Not defended: which secrets a document may name is still the whole account.
ADR-0055 bounds what a *runner* may decrypt to the work the hub handed it; it
does not bound what that work may reference. A `developer` holds `flows:write`
and `exec:run`, and `Store.Enqueue` accepts an explicit draft version for
smoke-testing, so that role can deploy a draft naming any secret in the
account, queue it, and send the value wherever the document says. The lease is
the assignment, so the grant covers it. ADR-0054 made publishing the privileged
act and ADR-0055 §3 honours that on the non-queue path; the queue path predates
the question and does not. Granting `SHIFT_ALLOW_LOCAL_EGRESS` also re-opens
broad internal-network access to every flow in the deployment, which is the
operator's decision to make and is the reason it moved there.

### A compromised connector

A connector is a signed third-party binary the runner spawns.

Defended: it is a separate OS process with an allowlisted environment, so it
cannot read `SHIFT_HUB_TOKEN`, the KEK path, or anything else the runner holds.
It receives config for its own action and the record stream, nothing more.
Runners verify the Ed25519 signature and re-hash the artifact on every use, and
`SHIFT_REQUIRE_SIGNED=1` removes the unsigned local-directory path entirely.

Not defended: signing says who published a binary, not what it does. There is no
seccomp profile, no namespace, no filesystem confinement beyond `fs`'s own
roots. A malicious connector runs with the runner's uid and can reach whatever
that uid can reach, including the network. Treat the connector set as trusted
code and pin it.

### A compromised runner

Defended: a runner holds nothing durable, so losing one loses nothing. Kill -9
mid-flow and the lease expires and another runner finishes the task, which
`hub/e2e/crash_recovery_test.go` proves against real processes and real
Postgres. The hub rejects results from an expired lease, so a resurrected zombie
cannot overwrite a completed task. Secrets exist in plaintext only in runner
memory and only for the duration of a task.

Since ADR-0055 a runner credential on its own resolves nothing. The three
resolve routes require an `X-Shift-Task-Grant` header, and a grant is minted
only inside the transaction that leases a task. It covers that task's
references and the ones folded in from the connections it uses, it names the
runner it was issued to, it is single-use, and it dies with the lease rather
than on a timer of its own. Executions that never enter the queue declare an
execution intent first, which the hub authorizes against a published version it
chooses, so a runner cannot ask for a flow the hub never exposed to it. The
register holds it as TC-050 to TC-063, thirteen closed rows and one, TC-056,
retracted as the weaker first attempt at the same rule.

Not defended: bounding the blast radius is not removing it. A compromised
runner still holds plaintext for the work it is legitimately executing. It also
declares its own intents, so if the hub exposes a webhook or a gateway route to
it, it can mint a grant for that flow at any time without a caller. The
reachable set is the secrets referenced by the published flows the hub exposes
to that runner, which is the smallest set a working runner can have.

### An attacker on the DMZ network, or a compromised gateway

Defended: the gateway holds no database connection, no KEK, no user secret and
no durable payload, and it never opens a connection inward. It has no roster or
certificate of its own; the hub pushes both. When no runner is parked it answers
503 rather than queueing, so there is nothing buffered to steal.

Not defended: request and response bodies stream through the gateway, so
whoever controls the gateway process sees the traffic passing through it while
it passes. The gateway is deliberately not a WAF; put a product that carries
that insurance in front of it if you need one.

### A malicious or unexpected IdP identity

This was the worst gap in the system until 2026-08-23. The hub used to
provision a user row on first sight of a token the configured IdP signed, with
`users.role` declared `TEXT NOT NULL DEFAULT 'admin'`, so pointing it at an
organization-wide tenant made it a public admin signup form.

Defended now, by [ADR-0054](../adr/0054-hub-authorization.md). A verified
identity is admitted only by an `identity_grants` row matching its subject, its
verified email, or an IdP group (migration `0024_authorization.sql`); most
privileged wins within a group kind. An identity nothing matches gets no access
and no user row. On the API it is the same opaque 401 every other
authentication failure returns, so it cannot be used to find out which
identities the hub knows; the browser callback answers 403 and says what is
missing, because the person is at a login page and a redirect loop reads as a
broken hub. Admin is divided too: every route requires one
permission from `hub/internal/perm`, `flows:write` is not `flows:publish`, and
`secrets:write` and `users:admin` are admin-only. Grants are administered over
the API. TC-044 and TC-045 hold both halves, and the negative cases are most of
the coverage.

Not defended: the IdP still decides who may present a token at all, and a grant
written against a group is worth exactly what that group's membership is worth.
First access still comes from a token. `SHIFT_HUB_BOOTSTRAP_ADMIN` seeds the
first grant and does nothing on any later boot, so it cannot re-grant access an
administrator revoked. `SHIFT_HUB_ADMIN_TOKEN` is different: it carries every
permission for as long as it is set, regardless of the grant table, which is
what makes it a break-glass credential and what makes leaving it set a
liability.

## 4. Open gaps, collected

| Gap | Status |
|---|---|
| Any accepted OIDC identity becomes a hub admin | **Closed** by [ADR-0054](../adr/0054-hub-authorization.md): an identity is admitted only by an `identity_grants` row, and one nothing admits gets no access and no user row (TC-044) |
| Admin is one undivided privilege over 63 routes; no user-administration route exists | **Closed** by the same: routes require one permission each from `hub/internal/perm`, and grants are administered over the API (TC-045) |
| A runner credential resolves every secret in the account | **Closed** by [ADR-0055](../adr/0055-task-scoped-secret-capability.md). All three resolve routes require a grant; a grant is minted only inside the transaction that leases a task, covers that task's transitive references, is runner-bound and single-use, and dies with the lease. Non-queue executions declare an intent the hub authorizes against a published, exposed version, so the runner no longer names the flow (TC-050 to TC-063). TC-056 was a weaker first cut of that rule and is retracted in the register. Residual: a runner still resolves the secrets of the work it is genuinely assigned |
| A `developer` can queue an unpublished draft naming any secret in the account | **Open**, noticed 2026-08-24 while reconciling this document with the code. `Store.Enqueue` accepts an explicit draft version for smoke-testing and the lease grants whatever that document references, so `flows:write` plus `exec:run` reaches any secret in the tenant and can route it to a destination of the author's choosing. ADR-0055 §3 closed exactly this shape on the non-queue path; the queue path predates the question. No ADR yet |
| `allow_local` lets a flow author disable the network guard, and SSH host-key, STARTTLS and plaintext-credential checks | **Closed.** Internal egress is now a deployment capability, `SHIFT_ALLOW_LOCAL_EGRESS`, delivered through the `sdk/host` env allowlist; a document's `allow_local` is only a request (TC-046, TC-047). Granting it still opens broad internal-network access — it is the operator's decision to make, which is the point |
| Connectors have no sandbox beyond process separation and an environment allowlist | No ADR yet. WASM via wazero is the anticipated shape ([ADR-0001](../adr/0001-connector-isolation-grpc-subprocess.md)) |
| Runner control API is open when `SHIFT_RUNNER_USERS` is unset | Bounded. An unset user list now confines the bind to loopback — runnerd **refuses to start** on any other address (TC-042), so "open" and "reachable" can no longer be true at once |
| Spill files are unencrypted on runner scratch. They are unlinked at creation so they vanish on exit, but they are readable while a task runs by anything with the runner's uid | Deliberate. A durable encrypted payload store is deferred enterprise work ([ADR-0014](../adr/0014-test-mode-data-capture.md)) |
| No release workflow exists, no SBOM, no container image signing. Connector artifacts are signed; the images that run them are not | Open, `docs/dev/08-release-ops.md`, issue #9 |
| The supply-chain CI tier is a stub, not wired into the merge gate and dispatch-only | Open, `.github/workflows/supply-chain.yml` declares this in its own header |
| Rate limiting is per-process and off by default | Deliberate ([ADR-0021](../adr/0021-rate-limiting.md)): it is overload protection, not a global quota |
| Tenancy is row-level account scoping in one database, not per-tenant crypto or compute isolation | Deliberate for now. Multi-tenant signup UX and per-tenant capability scope are deferred |
| The compose and k8s bundles ship hard-coded dev credentials | Deliberate and labelled in-file. They are demos, not deployments |

## 5. What is proven rather than asserted

These are the properties with a test that fails if the property breaks. The
full register, one row per ADR invariant, is
[`docs/assurance/test-conformance.md`](../assurance/test-conformance.md).

- Payload never reaches the hub, including on the failure path.
  `hub/e2e/errorleak_test.go`, `hub/e2e/webhook_test.go`, and the
  `engine/payloadtest` gate.
- Secrets are never at rest in plaintext. `hub/e2e/secrets_test.go`.
- Unsigned connector artifacts are refused. `hub/e2e/signed_artifact_test.go`
  covers the full v2 descriptor supply chain.
- A killed runner loses no work. `hub/e2e/crash_recovery_test.go` kills real
  `runnerd` processes against real Postgres.
- A schedule fires exactly once per tick under contention.
  `hub/e2e/schedule_test.go`.
- A connector subprocess cannot read the runner's `SHIFT_HUB_*` environment.
  `sdk/host/env_test.go`.
- A runner decrypts only what its own work references, and only while the lease
  that justified it is alive. `hub/internal/store/taskgrants_test.go` and
  `hub/internal/api/taskgrants_test.go`, including the theft cases that assert
  the legitimate holder's single use survives the refusal.
- An identity the IdP verifies is not thereby authorized.
  `hub/internal/api/oidc_secrets_test.go`, which asserts a refused identity
  leaves no user row.
- The gateway forwards no client-supplied identity. Fuzz target
  `FuzzIngressNeverForwardsAClientIdentity`.
- The gateway serves under deny-all egress. `deploy/k8s/10-netpol.yaml` plus the
  walkthrough in `deploy/k8s/README.md`.

## 6. Reporting a vulnerability

See [SECURITY.md](../../SECURITY.md) at the repository root.
