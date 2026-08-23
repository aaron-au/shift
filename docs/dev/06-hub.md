# 06 — Hub: the durable control plane

> Code: `hub/`. Decisions: ADR-0002 (topology/durability), ADR-0009
> (control API), ADR-0010 (OIDC/tenancy/secrets), ADR-0011 (registry),
> ADR-0012 (scheduler). Status: M4a and M4b complete, and everything below is
> built on top of them — M5d and M5.5 (studio), M6a–M6e (metrics, audit, rate
> limiting, usage metering, marketplace), plus ADR-0047 (connector pinning,
> currency, EOL, bulk upgrade), ADR-0048 (test tier), ADR-0054 (grants and
> permissions) and ADR-0055 (task grants). `PLAN.md` is the milestone list of
> record; this file describes what the code does.

## What the hub is (and is not)

The hub owns **all durable state**: runner identity, users, flow versions
(+ publish state), the task queue, attempt history, schedules, secrets
(encrypted), the connector registry, audit. It never touches payload
data — flow documents and result summaries are control-plane metadata;
records stream only through runners and their connector subprocesses.
Secrets are control-plane config: the hub decrypts them transiently for
the runner resolve path and nothing else.

`hubd` itself is **stateless over Postgres**. Run N replicas behind any
LB: the queue coordinates claims via `FOR UPDATE SKIP LOCKED`, migrations
serialize on advisory lock 823400, scheduler passes on 823401, and
bootstrap-admin seeding on 823402 (ADR-0054 §3 — replicas all start at
once, so "only the first grant" has to be enforced, not hoped for). HA
Postgres is the HA story (per ADR-0002).

## Module layout

```
hub/
  cmd/hubd/            flags/env, migrate-at-boot, HTTP(S) serving, scheduler loop
  cmd/shift-bootstrap/ compose-bundle one-shot: certs+KEK ("certs"), seed ("seed")
  internal/store/      pgx pool + embedded migrations + all SQL
    migrations/0001..0025_*.sql  schema, applied in filename order (see the
                                 schema section below; the directory is the
                                 authoritative list, this doc is not)
    ── the .go files below are a sample; the packages are the full list ──
    runners.go         registration tokens, runner identity, secret auth
    users.go           OIDC users (identity + login audit), Users()
    grants.go          identity_grants: membership + role resolution (ADR-0054)
    flows.go           flow upsert, monotonic versions, publish workflow
    queue.go           enqueue/claim/heartbeat/complete/fail + reaping (enqueueTx shared with FireDue)
    schedules.go       cron schedules + FireDue (the exactly-once core)
    secrets.go         envelope blob CRUD (no crypto here)
    connections.go     reusable connector config + published-flow usage lookup
    registry.go        publisher keys, content-addressed blobs, versions
    stats.go           dashboard overview counters
  internal/api/        HTTP handlers; admin(OIDC/break-glass) + runner realms
    ── again a sample: roughly one file per area, plus the embedded studio ──
    auth.go            identity context, middlewares, /auth/* browser login
    secrets.go connections.go registry.go schedules.go routes.go gateways.go
    dashboard.go ui.html
  internal/perm/       the permission vocabulary + the five fixed roles (ADR-0054)
  internal/oidcauth/   go-oidc wrapper (Verify + code-flow Exchange) + oidctest fake IdP
  internal/kek/        KEK Provider interface + local key-file impl
  internal/secrets/    envelope service (DEK seal/open, KEK rotate)
  internal/pki/        the control-plane CA: issues runner and gateway client
                       certificates (ADR-0044/0041)
  internal/scheduler/  tick loop + robfig/cron parser isolation (ParseCron/NextAfter)
  internal/connpolicy/ per-deployment connector allow/deny (ADR-0015)
  internal/gwsync/     derives each gateway's intended config from hub state
  internal/gwpush/     pushes that config out to the gateways (ADR-0038)
  internal/ratelimit/  per-process token-bucket limiter, three classes (ADR-0021)
  internal/telemetry/  OTel meter behind a Prometheus exporter → GET /metrics (M6a)
  internal/pgtest/     test-only: SHIFT_TEST_PG or throwaway pg_ctl cluster
  e2e/                 crash recovery, exactly-once schedules, signed artifacts,
                       secrets-never-at-rest (real processes, real Postgres)
```

Dependency direction: `hub → pkg/flowdoc + pkg/consign → engine/record`
(path parsing for deploy-time validation only). The hub never imports `sdk`,
`stream`, or anything that moves records. Its direct non-stdlib dependencies
are the whole of `hub/go.mod`'s `require` block, and adding to that list is a
decision, not a convenience:

| Dependency | What for |
|---|---|
| `jackc/pgx/v5` | the Postgres driver and pool |
| `coreos/go-oidc/v3` + `go-jose/go-jose/v4` + `golang.org/x/oauth2` | JWKS validation and the OIDC code flow |
| `robfig/cron/v3` | cron parsing only, isolated behind `internal/scheduler` |
| `prometheus/client_golang` + four `go.opentelemetry.io/otel` modules | the M6a metrics stack (`otel`, `otel/metric`, `otel/sdk/metric`, `otel/exporters/prometheus`) |
| `golang.org/x/time` | the rate limiter's token bucket |

## Schema (migrations/0001–0025)

v1: `accounts` → `runner_registration_tokens` / `runners` (secrets stored
as SHA-256 only) → `flows` + `flow_versions` → `tasks` → `task_attempts`
→ `audit_log`. v2: `users` (OIDC identity = UNIQUE(issuer,subject), plus a
role — two values until `0024` widened it to five), `secrets` (ciphertext
+ wrapped_dek + kek_id; AAD binds
ciphertext to the secret name). v3: `flow_versions.status`
draft|published + `flows.published_version` — **version 0 resolves to the
published version everywhere**. v4: `schedules` (cron, next_fire_at,
last_* bookkeeping; UNIQUE(flow_id)). v5: `publisher_keys`,
`connector_blobs` (content-addressed by SHA-256, deduped),
`connectors`/`connector_versions` (Ed25519 signature + key ref, yankable).
v6 adds, incrementally: `connector_versions.descriptor` (ADR-0018),
`audit_log.account_id`, `direct_executions`, `webhooks`, `usage_events`,
and `connections` (reusable connector config, ADR-0034 — references only,
never a credential).

Beyond v6 the series stops being versioned in prose and is simply applied in
filename order — the directory is the authoritative list. In date order:
`0012` task checkpoints (ADR-0037), `0013` async execution status (ADR-0042),
`0014` runner certificates (ADR-0044), `0015`–`0017` gateways, install tokens
and routes (ADR-0038/0049), `0018`–`0020` connector pins, compatibility and
EOL (ADR-0047), `0021`–`0022` the test tier and its usage dimension
(ADR-0048), `0023` bulk connector upgrades (ADR-0047 §9), `0024`
`identity_grants` + the five-role vocabulary (ADR-0054), `0025` `task_grants`
and `0026` `execution_intents` (ADR-0055).

Also in v2's `users`: the `role` column's default was `admin` until `0024`
made it `viewer`. That default was the ADR-0054 vulnerability, and it is
recorded here because a schema history that hides its own mistakes teaches
nobody anything.

Task states: `queued → leased → completed | failed` (requeue loops
`leased → queued`). Partial indexes: the claim scan, idempotency
uniqueness, and `schedules_due (next_fire_at) WHERE enabled`.

## Tenancy

Every auth middleware calls `store.WithAccount(ctx, id)`; every store
query filters on it (`accountID(ctx)` falls back to the seed account for
unscoped callers like bootstrap). Runners carry their account from
`AuthRunner`; users from their row; break-glass maps to the default
account. Cross-account isolation is regression-tested (two-account store
test covering Claim/Tasks/GetTask/Runners/secrets).

## The lease lifecycle

```
enqueue      INSERT … ON CONFLICT (idempotency) DO NOTHING → existing id on replay
claim        reap expired ⭢ UPDATE oldest queued (same account) via SKIP LOCKED
             ⭢ attempt++, lease_expires_at = now()+TTL ⭢ task_attempts row
heartbeat    extend lease iff still held AND not expired (409 otherwise)
complete     terminal iff leased_by matches (zombie results → 409)
fail         requeue while attempt < max_attempts, else terminal
reap         at claim time AND every scheduler tick (crash visibility)
```

Both reap statements (terminal-fail and requeue) carry the
`attempt < max_attempts` guard: they are separate round-trips with independent
`now()`, so without the guard on the requeue path a lease expiring in the
window between them could exceed `max_attempts` by one (issue #12).

**Delivery policy (flow-level, ADR-0002).** A flow document's `delivery` field
sets its dispatch intent for hub-queued triggers: `at_least_once` (default —
re-dispatch a dead runner's task; idempotency keys dedupe side effects) or
`at_most_once` (non-idempotent flow — cap `max_attempts` at 1 so a lost runner
fails terminally rather than risk a double effect). The cap is applied at
enqueue (`effectiveMaxAttempts`, shared by `Enqueue` and `FireDue`) and a
trigger cannot raise it — the flow's safety intent wins. Webhooks are
runner-direct (ADR-0016), not hub-queued, so this policy does not apply to them.

The heartbeat carries more than liveness. Under ADR-0037 it also brings the
runner's **resume checkpoint** — `HeartbeatWithCheckpoint` writes the cursor
(migration `0012_task_checkpoint.sql`) behind the same lease check as the
heartbeat itself, and `Claim` hands it back on the next attempt. Gating the two
together is the point: a runner whose lease expired has been superseded, and
letting it write a cursor would let a zombie rewind the attempt that replaced
it.

Timing knobs (api.Options / hubd flags): `LeaseTTL` 30s default —
runners heartbeat at TTL/3. Long-poll `wait_seconds` capped at 30s.
`-status-sweep` sets how often expired async-execution rows and spent task
grants are pruned.

**Rate limiting (M6c, ADR-0021).** `api.Options.RateLimit` fronts the control
API with a per-process token bucket (`internal/ratelimit`) in three classes,
each **off by default** (`rps <= 0`):

| Flag / env | Class | Keyed by |
|---|---|---|
| `-rl-admin-rps` / `SHIFT_HUB_RL_ADMIN_RPS` | admin | the authenticated human identity |
| `-rl-runner-rps` / `SHIFT_HUB_RL_RUNNER_RPS` | runner | the runner id |
| `-rl-public-rps` / `SHIFT_HUB_RL_PUBLIC_RPS` | public | client IP |

The `public` class is the one that matters: `a.publicLimit` wraps every route
that answers before authentication — the dashboard page, `/api/v1/authinfo`,
`/metrics`, the three `/auth/*` legs and `POST /api/v1/runners/register`. Over
limit is 429 + `Retry-After`. Limits are **per replica** by design. This is
overload and abuse protection, not quota accounting; quota belongs to the
external billing platform, which is not the hub (see "Usage metering").

## Scheduler (ADR-0012)

Every replica ticks (`-sched-interval`, 5s default); `store.FireDue` is
one transaction: try-advisory-lock 823401 (liveness) → `SELECT … FOR
UPDATE SKIP LOCKED` on due rows → per row, enqueue with idempotency key
`sched:<schedule_id>:<stored tick RFC3339 UTC>` and advance
`next_fire_at = NextAfter(cron, dbNow)` atomically. Postgres `now()` is
the only clock. Missed ticks fire once, then jump forward. Unpublished
flows and unparseable crons park with `last_error` instead of wedging
the pass. The `sched:` idempotency prefix is reserved (422 on user keys).
Proof: FireDue contention test (N schedules, 2 stores, exactly N tasks)
+ two-replica e2e with a mid-race shutdown.

## Auth model (M4b)

- **Human realm**: OIDC bearer JWT (or the session cookie set by the
  `/auth/login → IdP → /auth/callback` browser flow — the cookie IS the
  verified ID token; stateless, HA-safe).
  Break-glass `SHIFT_HUB_ADMIN_TOKEN` (≥16 chars, constant-time) stays
  for bootstrap/automation — audited as `admin:break-glass`, warn-logged
  when OIDC is also on, unset it in production. It carries every permission:
  a break-glass credential that cannot recover the deployment is not one.

### Authorization: grants and permissions (ADR-0054)

A verified token is **not** admitted on sight. Until ADR-0054 it was: users
JIT-provisioned at the `users.role` column default of `admin`, so any identity
the IdP would verify administered the whole control plane.

- **Membership is a grant.** `identity_grants` maps an identity facet to a
  role: `subject` (issuer+sub), `email` (verified only), or `group` (any entry
  of the configurable groups claim, `SHIFT_HUB_OIDC_GROUPS_CLAIM`). Precedence
  is subject → email → group; the first KIND that matches wins, and within the
  group kind the most privileged role wins so adding a group never removes
  access. **No grant ⇒ no access and no user row is written.** The API path
  answers 401, the same opaque failure every other authentication outcome
  gets, so it cannot be used as an oracle for which identities are known; the
  browser callback answers 403 with a message naming what is missing, because
  the caller is at a login page and a redirect loop reads as a broken hub. A
  valid-but-unauthorized token must not become a database write.
- **Roles are fixed permission sets**, defined once in `hub/internal/perm`:
  `admin`, `publisher`, `developer`, `operator`, `viewer`. Every read
  permission is named `<area>:read` and `viewer` is *defined* as the set of
  them; a test asserts the two agree.
- **Routes require a permission, not a role**: `a.can(perm.X, handler)`. The
  two splits that carry the most weight are `flows:write` vs `flows:publish`
  (author ≠ promote) and `secrets:write`, which no role but `admin` holds.
- **Bootstrap**: the break-glass token, or `SHIFT_HUB_BOOTSTRAP_ADMIN`
  (an email, or `issuer|subject`) which seeds one admin grant **only when no
  grant exists at all** — inert on every boot after, so it is safe to leave in
  a manifest and cannot re-grant a revoked identity.
- **Administration**: `GET/PUT /api/v1/grants`, `DELETE /api/v1/grants/{id}`,
  `GET /api/v1/users` — all `users:admin`. Grants are who MAY log in; users is
  who has. A role is only authored on the grant, because a role edited on the
  user row would be overwritten by the grant at the next login.
- `GET /api/v1/me` returns the caller's permission set so the studio can hide
  what it cannot use rather than discover a 403.
- Upgrading: migration 0024 backfills a `subject` grant for every existing
  user at their current role, so nobody is locked out; the change is that no
  new stranger joins them.
- **Runner realm**: a single-use registration token, then either a **client
  certificate** (ADR-0044, preferred) or the original per-runner bearer secret
  (SHA-256 only). See "Runner credentials" below.
- `canOrRunner(need perm.P, …)` guards the endpoints both realms need
  (artifact resolve/fetch, trusted keys). It was `adminOrRunner` until
  ADR-0054; it now takes the permission the *human* side must hold, while the
  runner side needs only to be a runner — these are the routes its own
  signature-verification path depends on and it cannot ask a human for one. The
  runner check runs first (a hash probe, against an IdP round trip), but a
  failure there never short-circuits: an administrator whose credential needs no
  database must still get in during the outage they are investigating.
- Unauthenticated (rate-limited by the `public` class, keyed on client IP):
  `/` (static dashboard page), `/healthz`, `/readyz`, `/metrics` (M6a),
  `/api/v1/authinfo` (which login methods exist, nothing more), the browser
  login legs `/auth/login`, `/auth/callback` and `/auth/logout`, and
  `POST /api/v1/runners/register` — registration is pre-auth by definition and
  spends a single-use token, so the limiter is what bounds guessing at it.

### Runner credentials: mTLS (ADR-0044)

`SHIFT_HUB_RUNNER_CA_CERT` / `_KEY` (flags `-runner-ca-cert` / `-runner-ca-key`)
load the control-plane CA and the hub starts issuing runner client
certificates. The CA lives in **`internal/pki`**, which is also the one place in
the platform that signs anything: it issues gateway certificates too
(ADR-0049), and peers verify but never issue.

| | |
|---|---|
| `POST /api/v1/runners/register` `{token, name, csr}` | spends the single-use token, signs a certificate whose **subject is the runner id the hub just assigned**, returns cert + CA and **no secret** |
| `POST /api/v1/runners/certificate` `{csr}` (runner realm) | renewal, authenticated by the current certificate — no operator token |
| `DELETE /api/v1/runners/{id}` (admin) | decommission, which under mTLS **is** revocation |

Rules the issuer holds:

- **The CSR's subject is ignored.** Only its public key is used; the hub says
  who that makes you (ADR-0044 §5, ADR-0041 §3).
- **Proof of possession is checked** (`csr.CheckSignature`) — otherwise a valid
  registration token would let somebody have a certificate issued over another
  party's public key.
- **Client-auth only, no SANs, not a CA, ECDSA P-256+/Ed25519/RSA-2048+.** A
  runner dials and never serves.
- **24h default lifetime** (`-runner-cert-ttl`). Short lifetimes replace a CRL:
  a deleted runner's certificate stays cryptographically valid and its *name*
  stops resolving, so the next request is refused and the certificate ages out.

`SHIFT_HUB_RUNNER_AUTH` = `mtls` | `bearer` | `both` (default). `mtls` refuses
the weaker credential where it would be **issued** as well as where it would be
accepted, and `Handler` fails at startup if no CA is configured. `bearer` is
retained for deployments that terminate TLS at a proxy (ADR-0044 §4).

The listener uses `VerifyClientCertIfGiven`, not `Require` — it also serves the
dashboard. Still fail-closed for what matters: an invalid certificate aborts
the handshake, and only a **verified** chain populates `r.TLS.VerifiedChains`,
which is the only thing `authRunner` reads. Schema v7 (`0014`) makes
`secret_hash` nullable and records `cert_serial` / `cert_not_after` /
`cert_issued_at` for operations — never for authentication.

## Audit log (M6b)

`Store.Audit(actor, action, entity, detail)` appends an `audit_log` row, and
every human/admin **mutating** endpoint calls it. The `actor` comes from
`actor(r)` — `user:<email>`, `admin:break-glass`, or `runner:<id>`. Grep for
`Audit(` in `hub/internal/api/` for the current list; as of ADR-0055 it is:

| Family | Actions |
|---|---|
| flows | `flow.deploy`, `flow.publish`, `task.enqueue` |
| schedules | `schedule.put`, `schedule.delete` |
| secrets | `secret.put`, `secret.delete`, `secret.access`, `kek.rotate` |
| connections | `connection.put`, `connection.delete` |
| webhooks | `webhook.upsert`, `webhook.delete` |
| registry | `publisher-key.add`, `publisher-key.revoke`, `connector.publish`, `connector.yank`, `connector.unyank`, `connector.eol`, `connector.eol-clear`, `connector.collect`, `connector.upgrade-staged`, `connector.upgrade-published` |
| runners | `runner-token.create`, `runner.register`, `runner.certificate.renew`, `runner.delete`, `runner.set-tier`, `runner.set-labels` |
| gateways | `gateway.create`, `gateway.adopt`, `gateway.rotate-adoption`, `gateway.delete`, `gateway.set-trusted-proxies`, `route.create`, `route.delete`, `route.rotate-token` |
| authorization | `grant.put`, `grant.delete` |
| task grants | `task_grant.issue`, `task_grant.consume`, `task_grant.denied` (names only, never values) |
| execution intents | `execution_intent.open`, `execution_intent.denied` — the open row records the flow, the pinned VERSION, and which exposure justified it, because removing that exposure is the remediation |

The gateway and route actions all go through `gatewayConfigChanged`, which
audits **and** raises the gateway config generation in one call, so a change
cannot be recorded without also being pushed.

- **Read path:** `GET /api/v1/audit` (admin realm) — newest-first,
  account-scoped, keyset-paginated by descending id. Filters: `action`
  (exact, or a trailing-dot family like `secret.`), `actor`, `entity`,
  `before` (id cursor), `limit` (≤500). `?format=csv` streams a CSV export.
  Surfaced as the studio **Audit** window (+ Export CSV via authenticated
  fetch).
- **Account-scoped:** migration 0009 added `audit_log.account_id` (it was
  the one un-scoped control-plane table); `Audit` writes `accountID(ctx)`,
  `ListAudit` filters on it like every other list.
- **Deliberately not audited:** the runner task-lifecycle endpoints
  (`lease`, `heartbeat`, `complete`, `fail`, `reportExecution`). These are
  high-frequency **machine** actions (constant lease polling, heartbeats at
  TTL/3) already captured in the `task_attempts` history and the M6a
  metrics — auditing them is noise, not an audit trail.

## Secrets (ADR-0010)

`PUT /api/v1/secrets/{name} {"value":…}` seals under a fresh DEK
(AES-256-GCM, AAD = name), wraps the DEK with the active KEK
(`SHIFT_HUB_KEK_FILE`, 32 raw bytes, 0600 enforced). Flow docs reference
`{"$secret":"name"}`; deploy validates existence (422 with names);
**runners** resolve via `POST /api/v1/secrets/resolve` per task — the
value never lands in `tasks.document`, task reads, or logs (e2e-proven
with a sentinel). Every access = one `secret.access` audit row. KEK
rotation: new file active + old in `SHIFT_HUB_KEK_FILES_OLD` → restart →
`POST /api/v1/keys/rotate` (re-wraps DEKs only) → retire old file.
Without a KEK configured the secrets endpoints don't exist.

### Task grants: which secrets a runner may pull (ADR-0055)

ADR-0010 settled *where* resolution happens. It did not settle *what* a
runner may resolve, and until ADR-0055 the answer was "everything in the
tenant": `/secrets/resolve` took a caller-supplied list of names bound to
the account and to nothing else. One compromised runner process — the
component most exposed by design, since it reaches into customer networks
and hosts third-party connector binaries — drained the account in a
handful of requests.

A **task grant** binds a resolve request to the work that justifies it.

- `store.Claim` issues one **in the same transaction as the lease**. There
  is no state where a lease exists without its grant. It records the
  account, runner, task and attempt, an expiry equal to the lease expiry,
  the SHA-256 of a 256-bit token (hash only, like every other credential
  here), and the exact names reachable from that task's document:
  `SecretRefs()`, the connections it uses, **and the secret references
  inside those connections**. That last step is not optional — merging a
  connection introduces references the document never carried, so a grant
  that stopped at the document would break every flow using ADR-0034
  connections.
- The lease response gains `grant: {"id":…, "token":…}`, a **sibling** of
  `task`, never a field inside it — `store.Task` is serialised by task
  reads and the dashboard, and a live token must not travel there. The
  token is returned once.
- All three resolve routes (`/secrets/resolve`, `/connections/resolve`,
  `/task-config/resolve`) require `X-Shift-Task-Grant: <id>.<token>` and
  answer **403** without it. `ConsumeTaskGrant` checks, in one
  transaction: the grant exists; its hash matches (constant-time); it is
  unconsumed and unexpired; `account_id` matches the caller's account;
  `runner_id` matches the calling runner (a grant is **not**
  bearer-transferable); the task is *still* `leased` by that runner with
  an unexpired lease; and every requested name is in the granted set.
  Anything else is one opaque 403 — distinguishing "wrong runner" from
  "already consumed" is an oracle.
- **Consume last.** `ResolveUnderGrant` verifies, loads the connections,
  folds in their secret references, re-checks the folded set, decrypts,
  and *then* consumes. The first cut had this backwards and spent the
  grant before doing any of the work, so a connection deleted mid-flight
  or a KEK provider having a bad minute burned the runner's one use on a
  request that returned nothing. Two transactions, not one: `kek.Provider`
  may be a remote KMS, and holding a row lock across someone else's
  network call is how a slow dependency stalls a hub. The first is `READ
  ONLY` so a write added to it later fails loudly; the second re-runs
  every check and performs the conditional `UPDATE` that is the real
  single-use arbiter.
- The **live-lease** check is what makes this more than a token. A runner
  whose lease expired is already forbidden to report results (ADR-0009
  zombie-result rejection); it is now equally forbidden to decrypt.
- **Single use.** The runner resolves exactly once per attempt
  (`bind.Apply`, one round trip, before the pipeline is built), so a
  second use is a bug or a replay. A re-dispatched attempt gets a fresh
  grant from its own claim.
- `/task-config/resolve` folds in the secrets a connection itself
  references. Those were never in the request, so they are checked against
  the granted set separately before decryption — a connection edited
  between claim and resolve must not widen the grant.

Every issue and every consume writes an audit row (`task_grant.issue`,
`task_grant.consume`, `task_grant.denied`) carrying **names only**.

### Execution intents: non-queue work, ADR-0055 §3

**Non-queue executions** (webhook, gateway, direct, synchronous — ADR-0016)
have no lease. A lease is not just a row: it is the hub picking a task, a
version and a runner in one transaction, and everything above rests on it.
So these paths need an equivalent, and until 2026-08-23 they had a bad
one. `POST /api/v1/task-grants` took a runner-supplied `flow_name` and
authorized it against the union of **every stored version** under it. That
proved "some document with this name mentions this reference" and was
being read as "this runner is executing that document now". A stolen
runner credential could therefore mint grants for any flow in the tenant,
and because drafts counted, anyone with `flows:write` could put a
reference in an unpublished version and hand every runner in the fleet
authority over it.

The rule now is two steps, both runner realm:

```
POST /api/v1/executions/intent  {"id": "<invocation id>", "flow_name": …}
POST /api/v1/task-grants        {"execution_id": …, "secret_names": […], "connection_names": […]}
```

The hub creates an **execution intent** (`execution_intents`, migration
0026) only when the flow has a published version *and* the hub currently
exposes it to this runner — an enabled webhook on it, or a gateway route
to it whose label selector the runner's hub-asserted `runners.labels`
satisfy (ADR-0038 §5, ADR-0041 §3). The intent pins that published version
and the runner it belongs to, expires in two minutes, and is keyed by the
invocation id, so re-declaring an invocation is a conflict rather than a
second authorization. Unknown flow, unpublished flow and unexposed flow
all answer the same 403 `flow_not_assigned`: told apart, they let a
compromised runner enumerate the tenant's flows.

`IssueGrantForIntent` spends it in one transaction and computes the
authorized set from **that one version's** document plus the secrets
inside the connections it uses. Never a union, so a draft-only reference
is unreachable from this path by anyone. The grant inherits the intent's
expiry.

There is deliberately **no** exported "issue a grant for this scope" store
method. Both issue sites first establish an assignment the hub made —
`Claim` and `IssueGrantForIntent` — so the shape the review found cannot
be called again by accident.

The lost capability is real: a document POSTed straight at a runner's
control API resolves secrets only if its flow name matches a published,
exposed flow, and it gets that version's scope rather than its own.
Authoring against an unpublished draft with live secrets now goes through
the queue, where the lease is the assignment.

A stored row rather than a signed capability, deliberately (ADR-0055 §4):
an HMAC needs no table, but it cannot be revoked, cannot be single-use
without a table anyway, and cannot check that the lease is still live.
Expired and consumed grants are pruned by the existing `SweepStatus` pass
(`SweepTaskGrants`).

**Breaking wire change.** A pre-ADR-0055 runner sends no grant header and
therefore cannot resolve anything: its tasks that reference a secret or a
connection fail with `secret resolution: … 403`. Hub and runners upgrade
together. Tasks referencing neither are unaffected.

## Connections (ADR-0034)

A **connection** is a named, account-scoped, reusable connector config, so
a five-node SFTP flow carries the host and credential reference once
instead of five times — and rotating that credential is one edit rather
than one per node per flow.

`PUT /api/v1/connections/{name} {"connector":…,"config":{…}}` (admin),
plus `GET` (list/one) and `DELETE`. A node references one with
`"connection":"prod-sftp"` alongside its own operation config
(`flowdoc.Step.Connection` / `Endpoint.Connection`).

The config is **metadata, not payload**: it carries `{"$secret":"name"}`
references exactly as a flow document does, resolved runner-side, so the
hub stores a reference and never a credential. PUT validates those
references the same way a deploy does.

Three checks run at **deploy** (`checkConnectionRefs`), all from documents
the hub already holds — no descriptor is parsed, keeping ADR-0018's
"hub never reads the schema" intact:

1. every named connection exists (422, names listed);
2. the node's `connector` matches the connection's (422) — merging a
   `gen` node with an `sftp` connection would hand it fields it has no
   place for;
3. no node config key collides with one the connection supplies (422,
   `flowdoc.MergeConnectionConfig`). A collision is an **error, not an
   override**: last-write-wins is how one node ends up quietly pointing
   at a different host than its siblings, and it surfaces as a network
   fault rather than a config one. The comparison is top-level only, so a
   nested override cannot slip past as a non-collision.

`DELETE` **refuses with 409 `connection_in_use`** while any *published*
flow references it, naming them (ADR-0034 open question 1). Unpublished
drafts don't count — they can't be dispatched, so blocking on one would
make the connection undeletable for as long as a stale draft sat in
history.

Runners fetch what their task references via `POST
/api/v1/connections/resolve` (runner realm, documents only, unknown name
= 404 rather than a silent omission that would merge an empty config).
Connections are **not versioned** like flows: an edit takes effect
everywhere with no publish step, which is the point for rotation and is
ADR-0034 open question 3 if it ever bites.

## Connector registry (ADR-0011)

Publish: `POST /api/v1/publisher-keys` (base64 Ed25519 public key), then
`PUT /api/v1/connectors/{name}/versions/{version}?os&arch` with
`X-Shift-Publisher-Key` + `X-Shift-Signature` headers and the raw binary
as body (cap 128 MiB). The hub verifies the consign manifest signature
**before** storing — 403 stores nothing. Runners resolve
(`…/resolve?version=latest`) and fetch (`…/artifact`), verifying
key-trust + signature + digest fail-closed (see 04-runner.md). Blobs
live in Postgres, content-addressed, deduped; "latest" = newest publish.

**Marketplace (M6e).** On top of the signed registry:
- **Version history:** `GET /api/v1/connectors/{name}/versions` lists every
  published version (all os/arch, newest first, **including yanked** ones for
  provenance). `GET /api/v1/connectors` stays latest-per-name for the summary.
- **Yank / restore:** `POST /api/v1/connectors/{name}/versions/{version}/yank`
  (`{os,arch,yanked}`) withdraws a version — excluded from resolve/download
  **fail-closed**, still visible in history — or restores it. Admin, audited
  (`connector.yank`/`connector.unyank`).
- **Discovery metadata** (description/category/icon/tags) rides **in the signed
  descriptor** (`sdk.ConnectorMeta`, ADR-0018) — tamper-evident, and the hub
  still **never parses** it; the studio decodes it client-side to render the
  browse cards. A metadata-free descriptor stays byte-identical (v1 parity).
- **Publish tool:** `shift-consign publish` signs (v2 when a descriptor is
  bound, via `-descriptor` or `-describe`) and uploads in one step — the
  end-to-end path that previously lived only in an e2e test.
- **Studio:** the **Marketplace** window (searchable cards, categories, tags,
  per-connector version history + yank/restore).

**Capability policy (M5d, ADR-0015).** A per-deployment allow/deny list
(`SHIFT_HUB_CONNECTOR_ALLOW` / `SHIFT_HUB_CONNECTOR_DENY`) restricts which
connectors flows may use: a deploy referencing a disallowed connector is
rejected (422), and disallowed connectors are hidden from listing and
return 404 on resolve — cloud hubs hide dangerous connectors "not even
visible." Empty (self-hosted default) allows everything. Name-based and
hub-wide today; capability metadata and per-tenant scope are later adds.

## Test usage is metered, not capped (ADR-0048 §4)

There is no record limit, no wall-clock limit and no quota on test executions —
§2's core allowance was withdrawn. What replaces all of them is **measurement**:
test usage is metered, excluded from billing, and **visible**.

That is the whole control, and it works because §3 already removed every
unattended route into test capacity. The abuse path requires a person
repeatedly clicking run, which is self-limiting. So abuse becomes *observable*
rather than capped, and a fair-use clause handles the rare case. **Unmeasured is
the failure mode to avoid; uncapped is fine.**

`usage_events.test` (migration 0022) carries the dimension, taken from the
task's own marker at completion — it travelled with the work from the moment it
was enqueued, so the request context is never consulted.

- **`UsageReport.Totals`, `ByFlow` and `Series` are billable only.** A number
  mixing the two is a number nobody can invoice from.
- **`UsageReport.Test` is the same rollup over test executions**, reported
  beside it. Split with one `FILTER` pass rather than two queries, so a row
  cannot land in neither or both because a second statement saw a different
  snapshot.
- **`UsageByFlow.TestExecutions`** carries it per flow, because *"who is
  hammering test mode"* is the question the visibility exists to answer and an
  account total cannot answer it.
- **The export carries `test` as a COLUMN, not a filter.** The billing platform
  ingests a cursor stream and must classify what it receives without asking —
  and dropping test rows would also hide the usage this exists to surface.

Direct executions (webhook / API triggers) are never test-marked, stated
explicitly rather than defaulted: those arrive over the data plane as
production ingress, which §3 excludes by definition.

## The test tier (ADR-0048 §1/§3)

Testing an integration usually means running it against something real, because
the alternative is a second licensed environment. So people test in production
and the platform gets blamed for the outcome.

**Tier is a roster attribute, asserted by the hub** — exactly as placement
labels are (ADR-0041 §3). `PUT /api/v1/runners/{id}/tier` takes `production` or
`test`; a runner registers as production and nothing it sends is ever
consulted. The inverse is what makes it worth enforcing: a runner that could
self-assert `production` would escape metering, and one that could self-assert
`test` would receive work it should not see.

**Only two things mark work as a test execution:** the studio's run-now, and an
API execution passing `{"test": true}`. Not schedules, not webhook routes,
nothing that arrives unattended. That is not an abuse control, it is the
definition — a scheduled flow running on test capacity is a production flow
metered wrong. `Enqueue` and `EnqueueTest` are separate methods rather than one
taking a boolean: a trailing `bool` on a five-argument call is invisible at the
call site and transposes silently, and "who can mark work as test" is then a
grep for one identifier.

**The claim filter reads the roster, never the claim.** `Claim` looks up the
caller's tier and, for a test runner, restricts the queue to test-marked rows.

The converse is deliberately **not** enforced: test-marked work may also run on
a production runner. This is a considered deviation from the flattest reading
of §3 — forbidding it would mean run-now stops working entirely in every
deployment that has not registered a test runner, turning an additive
capability into a breaking change. The tier's purpose is to keep test load
*off* production capacity by choice, not to make testing impossible without it,
and the marker travels with the task either way so metering still knows what it
was.

**There is no test-capacity quota, deliberately.** ADR-0048 §2 originally
derived one from the licensed core budget and was withdrawn before being built
(2026-08-07): what a customer wants is "run this against my test environment
and do not let it touch production", and placement labels already choose *which*
runner while the tier stops that runner being handed production work. A core
allowance would have added a third mechanism that bought nothing — and "you are
out of test cores" is a bad refusal on the one path whose purpose is letting
somebody try something safely. What bounds test usage is §3 (no schedules, no
webhooks, so nothing unattended) plus fair use.

## Connector pinning (ADR-0047 §1)

A flow that does not say which connector build it runs takes whatever is
newest **at the moment a task dispatches** — so publishing `sftp v0.3.0` used
to change behaviour for every flow using sftp, on the next task, against live
data. Nobody chose that; it is what "resolve latest" means once a registry
holds more than one version.

The resolution machinery was already right. It ran at the wrong moment. So it
moved:

| | Before | Now |
|---|---|---|
| Draft | resolves latest at dispatch | resolves latest at dispatch |
| Published | resolves latest at dispatch | runs the build it was published against |

`PublishFlow` rewrites the version's document, filling `version` on every
unpinned connector step, **in the same transaction as the status flip** —
published-but-unpinned is precisely the state this removes, and a crash
between two statements would leave a flow in it permanently.

Four rules fall out, each of which is a test:

- **Already-pinned steps are left alone.** Republishing an unchanged document
  is a no-op, not a silent upgrade, and a rollback keeps the builds its version
  was published against.
- **A yanked version or a revoked key never becomes a new pin** — pinning fails
  closed exactly as resolution does.
- **A connector the registry does not know stays unpinned rather than blocking
  the publish.** The registry is optional: a self-hosted deployment may
  provision binaries into the runner's directory and publish no artifacts at
  all, and refusing here would make it mandatory by accident. The
  `connector-pin` review check (ADR-0042 §7) raises a warning naming every
  step still resolving to newest, which is where a typo shows up.
- **A stored document that no longer parses is left exactly as it is.**
  Publishing worked before pinning existed and still does; `/graph` already
  answers 422 for it.

On the runner, the pin travels on the step and reaches `connstore.Ensure`, so
`ResolveConnector` asks for an exact version instead of `""`. The process pool
is keyed by **name AND version**: two published flows may legitimately pin
different builds of one connector, and keying by name alone would hand the
second flow whichever build the first happened to start — the same silent
substitution, moved from the registry into the pool. The local connector
directory ignores the pin, deliberately: that is the dev path where an
operator drops in a binary and vouches for it, and `SHIFT_REQUIRE_SIGNED`
removes it entirely.

## Connector currency (ADR-0047 §4/§5/§6)

Pinning froze what a flow runs; retention decided what may be deleted. This is
the third question: how does a flow ever move **forward**?

**Every version declares what kind of change it is** (§6, migration 0019).
`?compat=compatible|behaviour-change|breaking` at publish, plus optional
`X-Shift-Release-Notes`. The default is **`unknown`, never `compatible`** —
defaulting to compatible would make every version published before the column
existed, and every publisher who forgot, claim to be safe. The class is
deliberately **not signed**: a publisher's own declaration is weak evidence
whatever we do with it, which is why §8 backs it with a compatibility suite in
CI rather than by minting a v3 manifest format for a field only humans read.

**Age advises; it never refuses** (§5). `connector-currency.behind` rides on
the deploy and publish responses and folds the **whole span**, not the last
hop — *"gen is 3 versions behind … 1 BREAKING (3.0.0), 1 behaviour change
(2.0.0), 1 undeclared (1.5.0)"* — because somebody crossing three releases
wants to know what is in all of them. An undeclared version is named as
undeclared: it is not a safe one, it is one nobody said anything about.

These notices live in `hub/internal/api`, **not** in `flowdoc`'s check
registry, and the split is load-bearing. A flowdoc check answers a question the
document answers on its own and gives the same answer everywhere, which is what
lets the runner, the CLI and the hub agree. "Is this pin three releases old?"
is a fact about the *registry at this moment*: it changes without the flow
changing, and it differs on two hubs holding different artifacts. In flowdoc it
would be a check that needs a database, or one that silently does nothing
wherever there is no registry.

**Publishing forward drags a flow forward** (§4). A version being published may
not pin a build that has fallen outside the support window (current and n-1);
the refusal names the step, the version and how far behind it is. This is where
the version limitation actually lives — bounded by the last time somebody
edited the flow rather than by a calendar, landing at the one moment a
developer already has it open.

Two exemptions, both deliberate:

- **A rollback is never gated.** Publishing a version at or below the current
  published one is an emergency action, taken when the current version is
  misbehaving, and it deliberately keeps its original pins (§1). Refusing it on
  currency grounds would deny somebody the one thing they need at the worst
  possible moment.
- **An unplaceable pin is not a stale one.** A connector provisioned outside
  the registry, or a version since collected, cannot be ranked — and "unknown"
  must not read as "old" and block a publish.

## Connector end-of-life (ADR-0047 §7)

Retention cannot touch a version a live flow pins — that is exactly what makes
GC safe — which leaves one gap: a build that is genuinely poisoned (a CVE in a
dependency, a protocol flaw) and still in use. EOL is the deliberate act that
closes it, and it is **reserved for security**. The routine upgrade path is §4
and §5.

Announced, escalating, then loud:

1. `POST /api/v1/connectors/{name}/versions/{version}/eol` with a deadline, a
   **required** reason, and where to go instead. The response **names** the
   published flows that will stop, because the next step is telling those
   people. Posting an empty body withdraws it — declaring one is a human act on
   a live system, and humans mistype version numbers.
2. Until the deadline the version resolves exactly as before, while
   `connector-eol.scheduled` rides on every deploy and publish of a flow
   pinning it. Severity stays `warn` and the **wording** escalates: flowdoc has
   two severities on purpose, so urgency belongs in the sentence somebody
   reads, not in a level nobody can rank.
3. At the deadline it stops resolving. `ResolveConnector` returns `EOLError`
   and the API answers **410 Gone**, not 404 — the runner puts that message in
   the task result, and the person reading it has a flow that worked yesterday
   and no other clue. "Not found" would send them looking for a typo. The
   artifact download refuses too, so a manifest cached before the deadline is
   not a way around it.

**They fail; they are not silently upgraded.** Swapping a connector underneath
live customer data without anyone testing it is precisely the risk this ADR
exists to remove, and doing it automatically on a timer would be the same
mistake with a clock attached. Failing after weeks of escalating notice is
honest.

Publishing a flow whose pin is already dead is refused (422) **in both
directions** — including a rollback, unlike the currency gate in §4. Rolling
back to a connector that no longer resolves gives nobody a working flow, so
blocking it costs nothing and saying so now beats a task failure in an hour.

EOL is version-level, not per platform: yank is per `(os, arch)` because a bad
*build* can be platform-specific, but a poisoned dependency is a property of
the release, and an EOL that left one platform live would be an EOL that did
not happen.

## Bulk connector upgrade (ADR-0047 §9)

Republishing flows one at a time after every connector release is the friction
that makes people stop upgrading — and a platform whose users have stopped
upgrading is one where a connector security fix ships to a registry nobody
moves to. Bulk is what makes the support window (§5) something an operator can
actually satisfy. But a mass republish is a mass change against live data, so
it is **three steps and never one button**:

| Step | Route | What it does |
|---|---|---|
| 1. Locate | `GET /api/v1/connectors/{name}/upgrade?to=` | Reports every published flow pinning this connector below the target, with the **folded** compatibility diff per flow. Read-only. |
| 2. Test | `POST /api/v1/connectors/{name}/upgrade/test` | Stages a draft per flow with the pin moved, queues a **test-tier** run of each draft (ADR-0048), returns a batch. |
| 3. Publish-all | `POST /api/v1/connector-upgrades/{id}/publish` | Publishes those drafts as one audited batch. **409 unless every flow passed.** |

Two properties make the staging load-bearing rather than ceremonial:

- **The draft that was tested is the draft that ships.** Step 3 publishes the
  exact documents step 2 ran — not equivalent ones rebuilt from the same
  inputs. Rebuilding at publish time would test one artifact and deploy
  another, and the difference would only appear when the registry moved
  between the two steps.
- **The target is fixed at stage time.** A release landing mid-batch cannot
  retarget it. Re-resolving "newest" per step would be the unannounced change
  the whole ADR removes, wearing a batch as a disguise.

Other decisions worth knowing:

- **Only each flow's current published version** is a candidate. Its
  predecessor is retained so a rollback has somewhere to land (§2);
  republishing it forward inside a bulk action would destroy exactly that.
- **Staging is all-or-nothing.** One unresolvable flow refuses the whole
  batch. A batch quietly missing a flow would pass its own gate and report
  success having left that flow behind.
- **"Not passed" includes still-running.** An absent result is not a good
  result; letting a leased task through would make step 2 decoration.
- **The batch is claimed before anything publishes**, so two operators
  pressing the button together produce one publish and one 409. The
  consequence is that a batch is **spent once pressed**, even if every flow in
  it was then refused: the fix is to stage a new one, not to re-press. That is
  the right way round — a retryable publish-all is a publish-all that can
  republish a flow twice, and the drafts are still there to stage again.
- **The same publish gates apply** (`publishGate`, shared with the single
  publish route): a flow whose *other* connector is stale or past EOL is
  refused and named in `failed`, and the rest of the batch still publishes. A
  bulk route that skipped those gates would be the way to publish what the
  ordinary route refuses — and the reason to reach for it would be that the
  ordinary route refused.

Migration 0023 holds `connector_upgrade_batches` + `connector_upgrade_flows`;
the flow rows are the audit record, carrying which build each flow moved off,
its draft version, and the review notices it carried at the moment it went
live. Studio: **Marketplace → Versions → Upgrade flows…**, which walks the
three screens and disables Publish until the tests are in.

## Connector retention (ADR-0047 §2/§3)

Pinning made a published flow immutable about which build it runs, which
raises the next question: when may a build ever be deleted? "Never" means
supporting v0.0.1 forever; "after N months" is a time bomb that breaks a flow
nobody edited. So retention is by **reference**, with a floor.

`flow_connector_pins` is the index (migration 0018), written from the pinned
document inside the publish transaction. It is derived state — the document
stays authoritative — which is the right way round: a disagreement is resolved
by re-reading the flow, never by trusting a table that drifted. Four features
read it and therefore cannot disagree about what "in use" means: yank warnings,
GC, EOL notices (§7) and bulk locate (§9).

**What is retained**

- The pins of each flow's **current published version and the one before it**.
  Counting every version ever published would keep everything forever — a
  superseded version keeps its `published` status on purpose, so it stays
  runnable — and counting only the current one would let a rollback land on a
  build that had been collected. `flow_versions.published_at` orders that
  history; a rollback republishes, so it moves to the front, which is correct.
- The newest **two versions of every connector**, referenced or not, so a
  rollback has somewhere to land.

**Two verbs, deliberately not conflated**

| | What it does | Effect on a running flow |
|---|---|---|
| `yank` | withdraws a version from **new** pins | none — existing pins keep resolving |
| collect | deletes the artifact | none by construction — it only takes what nothing references |

A yank response now carries `still_pinned_by`: the published flows still on
that version. Yanking does not stop them, which is what makes yank safe — but
the person yanking almost always believes it does, and reading it there beats
reading it in a support ticket.

`POST /api/v1/connectors/collect` **reports** and deletes nothing;
`?apply=1` deletes. The destructive-by-default version would have been a
mistake worth naming: publisher private keys are never server-side (ADR-0011),
so an artifact deleted by accident cannot be regenerated from anything the hub
holds. Blobs are content-addressed and shared, so bytes go only once no version
row points at them — deleting row and bytes together would destroy a build
another version deduped against.

## Direct executions (M5d-2, ADR-0016)

Push-triggered runs (webhook / direct API) execute entirely on a runner and
never enter the queue, so the runner reports their **metadata** afterwards —
`POST /api/v1/executions` (runner realm) → the `direct_executions` table
(account, runner, flow name, trigger, state, record counts, timing; **no
document, no payload**). `GET /api/v1/executions` (admin) lists them. This
gives the hub fleet load + history for work it never queued, without ever
touching payload.

## Usage metering (M6d)

The hub is **task control, not the account/billing platform** — that is a
separate, external system that does not exist yet. So the hub only *meters and
exports* usage; the future billing platform *pulls* it. `account_id` here is a
tenant key, never an account of record, and there is **no quota/plan enforcement
on the hub** (that belongs to the external platform).

`usage_events` (migration 0010) is an **append-only ledger**: one row per
terminal execution — queued tasks (`source='task'`) and direct/push runs
(`source='webhook'|'api'`). Each row is **metadata only** — `account_id`, `at`,
`source`, `flow_name`, `outcome`, `records_in`, `records_out`, `exec_seconds` —
never payload. It is written **inside the completion transaction** so a terminal
task always has its usage record: `finish()` (success), the terminal branch of
`Fail()` (a requeued attempt is not billed — it meters once it reaches a terminal
state), and `RecordDirectExecution` (atomic with the history row). Record counts
come from the runner's result (`parseResultMetrics`, best-effort → zeros on a
nil/malformed blob); `exec_seconds` from the start/finish timestamps. The ledger
is deliberately decoupled from `tasks`: the operational task row (and its large
`result` JSONB) may be pruned, but the usage record must survive, so metrics are
promoted to typed columns here rather than re-derived from `result`.

- **Read path:** `GET /api/v1/usage?since=&until=` (admin) — account-scoped
  rollup: totals, per-flow, daily series. RFC3339 bounds; default last 30 days.
  Surfaced as the studio **Usage** window.
- **Export pull:** `GET /api/v1/usage/events?since_id=&limit=` (admin) —
  cursor-based incremental pull the external billing platform ingests; `next` is
  the cursor for the following page (0 = caught up).
  A global/cross-tenant pull is future work (needs a system-scoped credential;
  the hub is not the account master).
- **CSV export:** `?format=csv` streams the same rows. Because a CSV header is
  optional in RFC 4180 and signalled in the *media type*, the response says
  which one it sent: `text/csv; charset=utf-8; header=present|absent`.
  `?header=absent` drops the names so a consumer paging the cursor can
  concatenate pages without a header row landing mid-file; the columns and
  their order are identical either way. The cursor also travels as
  `X-Shift-Next-Cursor`, so a headless consumer never parses the body to page.
  **The column list is a contract** with a billing consumer we cannot see, and
  is pinned by `TestUsageEventsExport`. New columns go on the END — a new name
  is ignored by name-based readers and leaves existing indices intact for
  positional ones. Inserting mid-list is the change that breaks a reader
  silently, with values of the right type in the wrong fields.
- **Deferred:** quota/plan enforcement (external platform) and engine
  **bytes-processed** (the engine measures `ArenaBytes` but never reports it;
  adding it needs byte accounting in `stream.OpStats` threaded runner→hub — a
  hot-path change, its own task).

## Webhook config (M5d-2 s3, ADR-0016)

Webhooks are authored on the hub and synced to runners. Admin CRUD:
`PUT /api/v1/webhooks/{name}` (`{flow_name, token, enabled}` — the token is
accepted in plaintext and stored only as a **SHA-256 hash**), `GET`/`DELETE`.
Runner realm: `GET /api/v1/webhooks/sync` returns each enabled hook on a
**published** flow with its token hash + the flow document; the runner
replaces its local registry from this (the hub is authoritative for attached
runners). The runner hashes an incoming hook token the same way to verify —
one path for hub-synced and locally-registered hooks. The `webhooks` table
holds metadata only; the hook payload never reaches the hub.

## Studio: flow graph view (M5d-3)

`GET /api/v1/flows/{name}/graph` (admin) returns the published flow's render
graph — `flowdoc.GraphView()`: nodes (steps, with role main|handler) + typed
outcome edges (success / complete / failure). Data-free, like everything
hub-side. The dashboard renders it as an SVG in a modal (green success/
complete edges, red failure edges to the dead-letter handler), reachable
from each flow row's "Graph" button.

**Builder canvas (M5.5 Phase B+C, ADR-0019).** The modal is a full editor.

- *Model.* On open, the dashboard loads the document (not `GraphView`) and
  normalizes it to an editable **graph-form model** (`toModel`): linear-form
  docs are lowered client-side to the same `source→ops→sink` step chain the
  runner builds, so both forms edit identically. Topology renders from a
  locally computed `clientGraph(model)` so edits show instantly with no
  round-trip.
- *Layout (Phase B).* Node positions live in the document's presentational
  `layout` field (`flowdoc.Document.Layout`, step-id → `{x,y}`, ignored by
  validation/`Plan`/engine; stale/missing keys fall back to auto-layout).
  Nodes drag (pointer deltas, 1:1 unscaled SVG).
- *Editing (Phase C).* Add nodes from the palette — one `connector` button
  (ADR-0024: a connector is one node and the verb dropdown decides whether it
  reads or writes, so there is no separate source and sink button), the five
  transforms `filter`/`project`/`coerce`/`flatten`/`aggregate`, and the v3 DAG
  nodes `tee`/`router`/`merge`. Delete nodes (edges referencing them are
  cleared); wire edges by dragging a node's
  happy (▸, right) or fail (▾, bottom) port onto another node — happy sets
  `onSuccess` (a per-node toggle switches to `onComplete`), fail sets
  `onFailure`; click an edge to remove it. A minimal inline editor edits each
  step's fields (typed fields for transforms).
- *Config forms (Phase D, ADR-0018).* On open the editor also loads
  `GET /api/v1/connectors` and decodes each connector's signed **descriptor**
  (base64 canonical bytes) into a catalog `{connector: {action: schema}}`.
  A connector step then gets a connector dropdown (catalog names + `@webhook`
  for sources) and an action dropdown (descriptor actions filtered by
  direction); the action's JSON Schema drives a typed config form — strings,
  numbers, booleans, enums, nested objects; `x-shift-secret` fields render a
  **secret picker** from `GET /api/v1/secrets` that inserts a
  `{"$secret":"name"}` ref. No schema (unpublished/v1 connector, `@webhook`,
  or none declared) falls back to a raw-JSON config editor.
- *Deploy.* "Deploy draft"/"Save layout" serialize the model with
  `cleanStep` (only type-relevant fields, dropping stale keys) and `PUT`
  `deployFlow` as a new draft. **`pkg/flowdoc` validation stays
  authoritative** — a 422 is surfaced inline in the builder window's own error
  element (`st.errEl`, the window's `.b-err`), never re-implemented
  client-side. It is per window rather than one page-wide banner because
  builders are per flow, and two open at once must not overwrite each other's
  errors.

- *Design-time review (ADR-0042 §7).* `flowdoc.Review(doc)` returns advisory
  `Notice`s — warnings first, each namespaced under the check that produced
  it — for the facts a flow's SHAPE decides silently: no `@response` ⇒ this
  route answers 202 and not the result; no `input` ⇒ it accepts anything;
  `scope: records` ⇒ only the first record was verified; `@response` plus a
  blocking operator ⇒ the caller's connection is held for the whole run.
  Checks are **registered** (`flowdoc.RegisterCheck`, init-time; the registry
  freezes at the first `Review`), so a deployment can add its own without
  touching the shared model. Served three ways: on the `deployFlow` 201 and
  the `publishFlow` 200 bodies, `POST /api/v1/flows/review` for an unsaved
  canvas, `GET /api/v1/flows/{name}/review[?version=N]` for a stored one
  (defaulting to the **latest** version, not the published one — reviewing a
  draft is how you decide whether to publish it), plus
  `GET /api/v1/review-checks` for the registered set. The studio renders them
  as a panel under the toolbar, badges the node each is about, and shows them
  in a **confirmation before publish**. Notices never block: `Review` returns
  no error, and a flow that reviews with warnings deploys and publishes
  exactly as before.

**Windowed shell (Phase E, ADR-0019).** The dashboard is an "OS-lite" desktop:
a left **dock** of tools, each toggling a draggable/resizable/closable
**window** (`initShell` + a small window manager). One singleton window per
dock tool — Overview, Flows, Tasks, Executions, Runners, Connections,
Gateways, Routes, **Marketplace** (the connector window, `win-connectors`),
Secrets, Audit, Usage — each wrapping the original render target by its
unchanged id, so `refresh()` and the render functions are untouched. The
builder is deliberately **not** one of them: it is a window rather than a
modal, but builders are per flow and created on demand, so the dock carries a
"New flow" launcher instead of a builder toggle. That is why the canvas and the
Tasks list sit side by side, and why two flows can be open at once.
Window open/position/size/z-order is **browser-only** state
(`localStorage`, never sent to the hub — it is not flow data); first run
opens Overview+Flows+Tasks. Flows rows carry a **version picker + Publish**
(publish or roll back to any version 1..latest via
`POST .../versions/{v}/publish`) and Run. The test-run capture overlay
(studio→runner read, ADR-0014) remains deferred.

## Dashboard

`GET /` serves the embedded single-file page (runner pattern): overview
strip (`/api/v1/stats`), flows with publish buttons + schedule editor,
recent tasks with attempt/telemetry drill-down, runners, registry,
secret names. Login via OIDC redirect or break-glass token prompt
(sessionStorage). The page is static; every data call is authenticated.

## Management windows

Everything the hub owns is now administrable from the shell rather than only
from `curl`. Four surfaces, all plain tables plus one inline form — this is
administration, not a canvas:

| Window | Covers |
|---|---|
| **Connections** | reusable connector config (ADR-0034); credentials stay `{"$secret":…}` references |
| **Gateways** | register (one-time install token), adoption state, **config drift**, certificate expiry, re-adopt, trusted proxies (ADR-0049) |
| **Routes** | public path → flow, caller token, runner selector, source allowlist, body cap (ADR-0038 §5) |
| **Runners** | hub-asserted labels, certificate expiry, revoke, registration tokens (ADR-0041/0044) |

Three details are load-bearing rather than cosmetic:

- **One-time credentials get a surface, not an `alert()`.** A registration
  token, a gateway install token and a route's caller token are each served
  exactly once; a dismissed dialog is an unrecoverable loss of the only copy.
  They render into `#once-host` with a copy button and stay until dismissed.
- **Gateway drift is the number to read.** `config_version` is what the hub
  intends, `pushed_version` is what the gateway last acknowledged, and the two
  differ exactly while a push is outstanding or failing.
- **Certificate expiry is shown in days.** An expired runner certificate looks
  identical to a runner that simply stopped polling, so the window that lists
  runners is the right place to distinguish them.

`store.Runner` grew `labels` and `cert_not_after` for this: a manager that
writes a value it cannot read back is a guess with a button on it.

**Marketplace** gained the retention half of ADR-0047: **Used by** lists the
published flows pinning a version (and whether each is running now or is a
rollback target), and **Housekeeping** reports unreferenced builds before
deleting any.

**Builder** now shows what a step actually runs: a **connection** picker
(filtered to connections for that connector — one for another connector is
config that cannot apply) and the **pinned version**, read-only with an unpin
action. The pin is recorded by publishing, never typed: a free-text version
would be a claim about an artifact nobody checked, and the registry is the only
thing that knows which builds exist.

The serialiser fix matters more than the pickers. `cleanStep` was dropping
`connection` — so opening a flow in the builder and redeploying it silently
stripped its host and credentials, moving the step back to inline config it did
not have. `version` would have gone the same way. `TestBuilderSerialiserCarries
EveryStoredField` now guards the whole set, because this is not an editing bug
class, it is silent data loss that reads as "the flow changed behaviour".

## Testing

`pgtest.DSN(t)` gives every test a fresh database: against
`SHIFT_TEST_PG` when set, otherwise a private `initdb`/`pg_ctl` cluster.
Store tests cover queue semantics, publish resolution, schedule firing
(incl. two-store contention), registry, secrets CRUD, tenancy isolation.
`oidcauth` tests run against an in-process fake IdP (runtime-generated
RSA key; mints expired/wrong-aud/wrong-iss/foreign-key tokens). API
tests cover realm matrices, viewer read-only, secret leak-freedom.
`e2e/` proves the milestone exits with real binaries and real Postgres:
kill -9 crash recovery, two-replica exactly-once schedules, the signed
artifact supply chain (incl. DB-tamper fail-closed), and
secrets-never-at-rest.

Failure-mode / load tests (issue #10): `TestStatementTimeoutFires` proves the
#8 `statement_timeout` actually cancels a runaway query (not just config);
`TestConcurrentClaimExclusive` hammers the queue with concurrent enqueues + 4
runners claiming in parallel and asserts `FOR UPDATE SKIP LOCKED` hands each
task to exactly one runner (none lost, none double-claimed).

## Operating it

```
docker compose -f deploy/compose.dev.yml up -d       # dev Postgres
head -c 32 /dev/urandom > kek.bin && chmod 600 kek.bin
SHIFT_HUB_ADMIN_TOKEN=$(openssl rand -hex 16) \
  bin/hubd -db postgres://shift:shift-dev-only@localhost:5432/shift \
           -kek-file kek.bin \
           [-listen 0.0.0.0:8400 -tls-cert hub.pem -tls-key hub-key.pem] \
           [-oidc-issuer https://idp… -oidc-client-id shift-hub \
            -oidc-redirect-url https://hub…/auth/callback]
```

`hubd -h` is the full list. The ones an operator reaches for beyond the above:

| Flag | For |
|---|---|
| `-listen` | bind address, default **`127.0.0.1:8400`** (loopback); `-tls-cert` / `-tls-key` terminate TLS and are what a non-local bind wants |
| `-runner-auth` | `mtls` \| `bearer` \| `both` (default), per ADR-0044 |
| `-runner-ca-cert` / `-runner-ca-key` / `-runner-cert-ttl` | the runner CA and its issued lifetime (24h default) |
| `-gateway-ca-cert` / `-gateway-ca-key` / `-gateway-cert-ttl` | the same for gateways (ADR-0049) |
| `-sched-interval` / `-status-sweep` | scheduler tick (5s) and the status/grant prune pass (10m) |
| `-rl-admin-rps` / `-rl-runner-rps` / `-rl-public-rps` | rate-limit classes, all off at 0 |
| `-connector-allow` / `-connector-deny` | capability policy (ADR-0015) |
| `-bootstrap-admin` / `-oidc-groups-claim` | first admin grant, and which claim carries groups (ADR-0054) |
| `-kek-files-old` | old KEKs kept readable across a rotation |

Deploy = `PUT /api/v1/flows/{name}`; **publish** =
`POST /api/v1/flows/{name}/versions/{v}/publish` (new deploys are
drafts); execute = `POST …/execute` (version 0 = published; 409 if none);
schedule = `PUT …/schedule {"cron":"*/5 * * * *"}`; observe =
`GET /api/v1/tasks/{id}` or the dashboard on :8400.

The full self-contained stack — Postgres, Dex, TLS certgen, seeded
registry, signed-only runner — is `make up` (see `deploy/README.md`).

## Postgres operational hardening (issue #8)

The hub is the availability keystone (ADR-0002), so the pool is bounded:

- **Timeouts** — every connection sets `statement_timeout` (default `30s`,
  `SHIFT_HUB_STMT_TIMEOUT`) and `lock_timeout` (default `5s`,
  `SHIFT_HUB_LOCK_TIMEOUT`), so a pathological query or lock wait can't hang a
  connection indefinitely. An explicit value in the DSN is not overridden.
  Caveat: a very large migration (e.g. a big index build) may exceed
  `statement_timeout` — raise it for that deploy.
- **Serialization / deadlock retry** — the queue runs at the default READ
  COMMITTED isolation with `FOR UPDATE SKIP LOCKED`, so serialization failures
  (`40001`) don't arise and deadlocks (`40P01`) are very unlikely (claimers skip
  locked rows rather than block). The scheduler tick already re-runs on the next
  interval if a pass errors, so a transient deadlock self-heals. Policy: if
  `40001`/`40P01` are ever observed under load, wrap the affected transaction in
  a bounded retry (a few attempts with backoff) — do not raise the isolation
  level platform-wide.
- **Backups / restore** — operators run regular base backups + WAL archiving
  (out of scope for the app; a deployment concern). **A backup is not proven
  until a restore has been tested** — the ops runbook must include a periodic
  restore drill. (Runbook itself: issue #9.)
- **Migrations are forward-only + advisory-locked.** For an *unsafe* schema
  change use **expand/contract** across releases, never a blocking rewrite in
  one step: release N adds the new shape (nullable column / new table) and
  backfills; release N+1, once nothing reads the old shape, drops it. This keeps
  each migration fast and lets a rolling deploy run old and new code at once.
