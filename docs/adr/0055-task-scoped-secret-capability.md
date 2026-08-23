# ADR-0055: A runner may decrypt only the secrets its work references

Date: 2026-08-23

Status: **BUILT (2026-08-23).** `task_grants` (migration 0025) is issued inside
the same transaction that leases a task, expiring at the lease's own
`lease_expires_at` so the two cannot drift; `hub/internal/store/taskgrants.go`
verifies token, account, runner, live lease and requested names in one
transaction before consuming it, and all three resolve routes refuse without
`X-Shift-Task-Grant`. Non-queue executions mint an equivalent grant through
`POST /api/v1/task-grants`, authorized only against references a stored flow
document of that name actually carries. Runner side: `hubclient` +
`runner/internal/bind` take the grant as a positional argument, so a path that
forgets it does not compile. **Breaking wire change** — hub and runners upgrade
together.

Extends ADR-0035 (runner secret delivery) and ADR-0010 (envelope secrets,
runner-pull resolution). Prompted by an external review (2026-08-23). Depends
on ADR-0054 for the human side of the same problem.

## Context

ADR-0010 put secret resolution on the runner deliberately: plaintext never
enters the queue, a task read, or a log. The runner pulls `{"$secret": name}`
references at execution time. That decision stands.

What it did not settle is *which* secrets a runner may pull. Today:

```
POST /api/v1/secrets/resolve   {"names": [ ...up to 100... ]}
POST /api/v1/task-config/resolve
POST /api/v1/connections/resolve
```

are wrapped in `a.runner(...)` and nothing more. The names are caller-supplied
and returned as plaintext. The request is bound to the account and to a valid
runner credential — and to nothing else. Not to a task, not to a lease, not to
an attempt, and not to the references that appear in the work the hub actually
handed this runner.

So a stolen runner credential, or one compromised runner process, reads every
secret in the tenant in a handful of requests. Runners are disposable workers,
frequently the most exposed component (they reach into customer networks and
host third-party connector binaries), and they are the component whose
credential is most likely to leak. The audit log records the extraction; it
does not bound it.

The runner has always *needed* only the references in the document it was just
given. The endpoint simply never asked.

## Decision

### 1. Every lease carries a grant

`store.Claim` issues a **task grant** in the same transaction that leases the
task. There is no state in which a runner holds a lease without a grant, or a
grant without the lease it was issued for.

A grant records: the account, the runner id, the task id and attempt, an
expiry equal to the lease expiry, the exact secret names and connection names
reachable from that task's document, and the SHA-256 of a 256-bit random token.
Only the hash is stored — the same rule the runner's own credential follows.

The authorized set is computed from the task's document: `SecretRefs()` plus
the connections it uses, plus the secret references *inside* those connections.
The transitive step matters — merging a connection can introduce a reference
the document never carried, and a grant that missed those would break every
flow using ADR-0034 connections.

The lease response gains `grant: {"id": ..., "token": ...}`. The token is
returned once, at issue, and never again.

### 2. Resolution requires the grant, and the grant is checked against live state

All three resolve routes require `X-Shift-Task-Grant: <id>.<token>` and refuse
without it. The hub verifies, in one transaction:

- the grant exists, its token hash matches (constant-time), and it is unconsumed
  and unexpired;
- `account_id` matches the caller's account and `runner_id` matches the calling
  runner — a grant is not bearer-transferable between runners;
- the task is **still** `leased` by that runner with an unexpired lease;
- every requested name is in the granted set.

Then it marks the grant consumed. Anything else is 403.

The live-lease check is what makes this more than a token. A runner whose lease
expired is already forbidden to report results (ADR-0009's zombie-result
rejection); it is now equally forbidden to decrypt. The two now say the same
thing, which is what they always meant.

**Single use.** The runner resolves exactly once per attempt —
`leaseloop.execute` calls `binder.Apply` once, one round trip, before the
pipeline is built. A second resolution against the same grant is a bug or a
replay, and both should be loud. A re-dispatched attempt gets a new grant from
its own claim.

### 3. Non-queue executions get an equivalent grant, or no secrets

Webhook, direct and synchronous executions never enter the hub queue
(ADR-0016), so they have no lease to hang a grant on. They get their own:

```
POST /api/v1/task-grants   {"flow_name": ..., "secret_names": [...], "connection_names": [...]}
```

The hub issues a grant **only for references that appear in a flow document it
already holds under that name**. A runner cannot obtain a secret by asserting
that some document it was handed locally happens to mention it.

This closes a real hole and costs one real capability: a document submitted
directly to a runner's control API that references a secret no stored flow
version references will now fail with a clear error naming the missing
reference. That is correct. Secret authority belongs to the hub, which owns the
secrets; accepting the runner's word for it would mean the runner's control
API — see the same review's finding on unauthenticated off-loopback binds —
was also a secret-exfiltration API.

A standalone runner with no hub still behaves as it always has: a document with
a secret reference fails with a clear error, because there is nothing to
resolve it against.

### 4. Why a stored grant rather than a signed token

A signed capability (HMAC or Ed25519 over the claims) needs no table and no
read. It also cannot be revoked, cannot be made single-use without a table
anyway, and cannot check that the lease is still live — the property doing most
of the work here. The hub is a Postgres-backed control plane already sitting in
the claim transaction; a row is the cheaper honest answer. Expired and consumed
grants are pruned by the existing retention sweep.

## Consequences

- New migration and table `task_grants`; new store methods `IssueTaskGrant` and
  `ConsumeTaskGrant`; three resolve handlers gain a verification step.
- `hubclient` carries the grant from `Lease` through `ResolveTaskConfig`;
  `leaseloop` and the runner-direct binder in `runnerd` thread it through. The
  binder API gains the grant as an explicit argument rather than reading it from
  ambient state, so a path that forgets it fails to compile.
- A runner that resolves twice per attempt now fails. That is intended, and the
  test suite must contain a case proving the second attempt is refused.
- The negative tests are the deliverable: cross-task, expired lease, wrong
  runner, unreferenced name, consumed grant, and absent grant must each be
  refused, and each test must fail if the check were removed.
- Deployments upgrade without operator action — grants are issued by the hub
  and consumed by the runner, and a runner and hub must be upgraded together.
  A pre-ADR-0055 runner against a post-ADR-0055 hub cannot resolve secrets, so
  this is a breaking wire change; it is recorded as one.
