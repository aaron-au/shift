# ADR-0055: A runner may decrypt only the secrets its work references

Date: 2026-08-23

Status: **BUILT (2026-08-23), revised the same day** after an adversarial
review found the queued half solid and the non-queue half hollow. §3 has been
rewritten and records what it used to say and why that was wrong.

`task_grants` (migration 0025) is issued inside the same transaction that
leases a task, expiring at the lease's own `lease_expires_at` so the two cannot
drift; `hub/internal/store/taskgrants.go` verifies token, account, runner, live
lease and requested names, then does the work, then consumes, and all three
resolve routes refuse without `X-Shift-Task-Grant`. Non-queue executions go
through an **execution intent** (`execution_intents`, migration 0026): the
runner declares the invocation, the hub authorizes it against an enabled
webhook or a matching gateway route on a published version it picks itself, and
the grant is computed from that one version. Runner side: `hubclient` +
`runner/internal/bind` take the grant as a positional argument, so a path that
forgets it does not compile. **Breaking wire change.** Hub and runners upgrade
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
- every requested name is in the granted set, including the names folded in
  from the connections the request asked for.

Only then does it mark the grant consumed. Anything else is 403.

**Consume last.** The same 2026-08-23 review found that the first
implementation had this backwards: it wrote `consumed_at` and committed, and
the handler did the real work afterwards. A connection deleted mid-flight, a
KEK provider having a bad minute, or a database blip therefore spent the
runner's one use on a request that returned nothing, and the runner failed the
task rather than retrying under its still-live lease. It failed closed, so it
never widened access. It made an ordinary operational error unrecoverable, and
the code comment claiming consumption happened after "every check" was false.

`store.ResolveUnderGrant` now verifies, loads the connections, folds in their
secret references, re-checks the whole folded set, hands the names out for
decryption, and consumes only once a complete answer is in hand. Two
transactions, not one: `kek.Provider` is pluggable and may be a remote KMS
(ADR-0010), and holding a row lock across a call to somebody else's service is
how a slow dependency becomes a stalled hub. The first transaction is `READ
ONLY`, so a write added to it later fails against the database instead of
quietly reintroducing consume-first. The second re-runs every check and then
performs the conditional `UPDATE` that is the actual single-use arbiter. Two
concurrent requests both reach it; exactly one wins, and the loser's values are
discarded unread.

The live-lease check is what makes this more than a token. A runner whose lease
expired is already forbidden to report results (ADR-0009's zombie-result
rejection); it is now equally forbidden to decrypt. The two now say the same
thing, which is what they always meant.

**Single use.** The runner resolves exactly once per attempt —
`leaseloop.execute` calls `binder.Apply` once, one round trip, before the
pipeline is built. A second resolution against the same grant is a bug or a
replay, and both should be loud. A re-dispatched attempt gets a new grant from
its own claim.

### 3. Non-queue executions need an execution intent, or no secrets

Webhook, gateway, direct and synchronous executions never enter the hub queue
(ADR-0016), so they have no lease to hang a grant on. A lease is more than a
row: it is the moment the hub picked a task, a version and a runner, all three,
in one transaction. Everything §1 and §2 buy rests on that. The non-queue paths
had nothing equivalent, and this section originally filled the gap with the
runner's own word.

#### 3a. What this section used to say, and why it was wrong

The first cut was one endpoint:

```
POST /api/v1/task-grants   {"flow_name": ..., "secret_names": [...], "connection_names": [...]}
```

authorized against the union of the references in **every stored version** of
the named flow. The reasoning at the time was that the hub should authorize
against a document it holds rather than one a runner asserts, and that drafts
had to count because the studio's run-now executes them.

An adversarial review on 2026-08-23 took that apart, correctly. The rule proved
"some stored version of a flow with this name mentions this reference". It was
being read as "this runner is executing that document now". Those are not the
same statement, and the distance between them is the whole vulnerability:

- **The flow name came from the runner.** Any flow in the tenant would do,
  including flows this runner has never been handed and will never run. A
  stolen runner credential minted short-lived grants for those flows' secrets,
  repeatedly, with no execution attached to any of them. Grants expired in two
  minutes; nothing stopped the caller asking again.
- **Drafts counted.** A `developer` holds `flows:write`, which is enough to
  write a connection and to deploy an unpublished version. Adding
  `{"$secret":"payroll"}` to a draft therefore handed every runner in the
  tenant authority over that secret. That turns `flows:write` into
  `secrets:read` by proxy, and the ADR-0054 publish separation never touched
  this path.
- **`task_id` was NULL, and `ConsumeTaskGrant` skips the live-lease check when
  it is.** So the one property doing most of the work in §2 was simply absent
  for every non-queue grant.

The mistake was substituting *provenance* (the hub holds this document) for
*assignment* (the hub gave this runner this work). Provenance is cheap to check
and proves almost nothing.

#### 3b. The rule now

Before a non-queue execution may obtain a grant, the runner **declares** it and
the hub **authorizes** it:

```
POST /api/v1/executions/intent   {"id": "<invocation id>", "flow_name": ...}
   → {"id": ..., "flow": ..., "version": N, "assignment": "webhook"|"gateway", "expires_at": ...}

POST /api/v1/task-grants         {"execution_id": ..., "secret_names": [...], "connection_names": [...]}
   → {"id": ..., "token": ...}
```

The grant endpoint no longer accepts a flow name. It accepts an intent, and
nothing else decides what may be authorized.

An **execution intent** (table `execution_intents`, migration 0026) records the
account, the runner it was issued to, the flow, the exact **published** version,
the invocation id, and a two-minute expiry. The hub creates one only when all of
these hold:

- the flow has a published version. A draft is not deployed work, and ADR-0054
  makes publishing the privileged act;
- the hub currently **exposes** that flow to this runner, either as an enabled
  webhook or as a gateway route whose label selector the runner's hub-asserted
  labels satisfy (ADR-0038 §5, ADR-0041 §3). Labels live on the `runners` row
  precisely so a runner cannot claim its way into a placement;
- the invocation id is new. It is the primary key, so a replayed declaration
  is a conflict rather than a second authorization.

Spending the intent is single-use, runner-bound and transactional, and the
grant it funds is computed from that **one pinned version's** document, plus
the secrets inside the connections that version uses. Never a union. A
reference that exists only in a draft is unreachable from this path by anyone.

The intent's expiry becomes the grant's expiry, for the reason a queued grant
expires with its lease: a capability that outlives its justification is a
standing key.

#### 3c. What this costs

Two round trips where there was one, on flows that use secrets. That is
acceptable here and would not be on the resolve path: `bind.Apply` returns
early with no hub call at all when a document carries neither a secret nor a
connection, so the cost lands only on executions that were already talking to
the hub, and ADR-0042's accept path is untouched. The intent call happens
inside the binder, not in the gateway exchange.

The capability lost is larger than the first cut's, and deliberately so. A
document POSTed straight at a runner's control API can now resolve secrets only
if its flow name matches a published, exposed flow, and it gets that published
version's scope rather than its own. Authoring against unpublished drafts with
live secrets is no longer possible through a runner. That is the correct trade:
the hub owns the secrets, and a runner's control API accepting an arbitrary
document must not double as a secret-exfiltration API.

A standalone runner with no hub behaves exactly as it always has. A document
carrying a secret reference fails with a clear error, because there is nothing
to resolve it against.

#### 3d. What was considered instead

**A document digest.** Have the runner present the SHA-256 of the document it
is about to run, and require it to match a published version. Tempting, because
it needs no table. It fails the test that matters: a runner holding the digest
of a flow it was never assigned still gets a grant, and a digest is not a
secret. It also breaks on a stale sync, refusing legitimate work for a window
after every publish. Version pinning gives the same guarantee about *which
document* without either problem.

**Carrying the intent on the `execution_status` row.** The rows look alike, and
reusing one would have avoided a table. But `execution_status` is caller-facing,
lives up to seven days, and is read over the internet through the gateway
(ADR-0042 §3), whereas an intent is a two-minute authorization no caller may
ever see. More decisively, most non-queue paths write no status row at all:
fire-and-forget deliberately writes none (§3d of ADR-0042), and neither the
synchronous `@response` path nor a plain `POST /hooks/…` writes one. Attaching
authorization to a row that is absent exactly where the authorization is needed
would have made the check optional in practice.

### 4. Why a stored grant rather than a signed token

A signed capability (HMAC or Ed25519 over the claims) needs no table and no
read. It also cannot be revoked, cannot be made single-use without a table
anyway, and cannot check that the lease is still live — the property doing most
of the work here. The hub is a Postgres-backed control plane already sitting in
the claim transaction; a row is the cheaper honest answer. Expired and consumed
grants are pruned by the existing retention sweep.

## Consequences

- New tables `task_grants` (0025) and `execution_intents` (0026); store methods
  `ConsumeTaskGrant`, `ResolveUnderGrant`, `OpenExecutionIntent` and
  `IssueGrantForIntent`; three resolve handlers gain a verification step.
- There is deliberately **no** exported "issue a grant for this scope" store
  method. Both issue sites are transactions that first establish an assignment
  the hub made: `Claim` (queue) and `IssueGrantForIntent` (non-queue). A
  primitive taking a caller-supplied scope is what the review found, so it is
  not available to be called again by accident.
- A non-queue execution costs two control-plane round trips (declare, then
  spend) instead of one, and only when the document references a secret or a
  connection. Documents with neither still cost none.
- Running an unpublished draft through a runner-direct path no longer resolves
  secrets. Publish it, or run it through the queue, where the lease is the
  assignment.
- `hubclient` carries the grant from `Lease` through `ResolveTaskConfig`;
  `leaseloop` and the runner-direct binder in `runnerd` thread it through. The
  binder API gains the grant as an explicit argument rather than reading it from
  ambient state, so a path that forgets it fails to compile.
- A runner that resolves twice per attempt now fails. That is intended, and the
  test suite must contain a case proving the second attempt is refused.
- The negative tests are the deliverable: cross-task, expired lease, wrong
  runner, unreferenced name, consumed grant, and absent grant must each be
  refused, and each test must fail if the check were removed. The revision adds
  six more: unassigned flow, draft-only reference, cross-runner intent, expired
  intent, replayed intent, and a failed resolve leaving the grant retryable
  (TC-058 … TC-063).
- Deployments upgrade without operator action — grants are issued by the hub
  and consumed by the runner, and a runner and hub must be upgraded together.
  A pre-ADR-0055 runner against a post-ADR-0055 hub cannot resolve secrets, so
  this is a breaking wire change; it is recorded as one.
