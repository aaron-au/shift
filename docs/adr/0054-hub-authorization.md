# ADR-0054: Hub authorization — permissions, membership, and the end of JIT admin

Date: 2026-08-23

Status: **BUILT (2026-08-23).** `identity_grants` (migration 0024) admits a
verified identity by subject, verified email or IdP group, and writes no user
row for one nothing admits; `hub/internal/perm` holds the permission
vocabulary and the five roles; all 63 human-realm routes name the one
permission they need. Grant administration is `GET/PUT /api/v1/grants`,
`DELETE /api/v1/grants/{id}` and `GET /api/v1/users`; bootstrap is the
break-glass token or `SHIFT_HUB_BOOTSTRAP_ADMIN`, which goes inert once any
grant exists. The migration backfills a subject grant per existing user, so an
upgrade locks nobody out.

Supersedes the authorization half of ADR-0009 (the two auth realms stay; what
an authenticated human may *do* changes). Closes issue #16 for the control
plane. Prompted by an external review (2026-08-23) that rated the previous
behaviour critical.

## Context

The hub has two auth realms — humans via OIDC with a break-glass admin token,
runners via a hashed bearer secret or mTLS (ADR-0009, ADR-0044). Authentication
is sound. Authorization is not, in three compounding ways.

**Any identity the IdP accepts becomes an administrator.** `users.role` is
declared `TEXT NOT NULL DEFAULT 'admin'` (migration `0002_oidc_secrets.sql`) and
`UpsertUserByOIDC` provisions on first sight of a verified token, joining the
context's account at the column default. There is no invitation, no membership
check, no group mapping. An organization-wide Entra tenant or a Google login
with no hosted-domain restriction is, in practice, a public admin signup form.

**Admin is one undivided privilege.** 63 of the hub's routes are wrapped in
`a.admin(...)`, whose only distinction is that a `viewer` may not use a
non-GET method. Reading the flow list and rotating the KEK are the same
permission. So are publishing a connector artifact, deleting every runner,
minting a gateway adoption token, and writing a secret.

**There is no way to administer users at all.** `store.SetUserRole` exists and
no route calls it. The only path from `admin` to `viewer` is hand-written SQL.

The blast radius is the whole platform, and it is the enabling step for
ADR-0055's finding and for author-controlled connector egress: "any accepted
identity" is the population that can currently do those things.

### Why this was not already fixed

The deferral was deliberate and recorded: real RBAC was judged milestone-sized
and blocked on a central identity platform that does not exist yet (the hub is
task control, not the account/billing plane). That reasoning was about the
*shape* of a full permission system. It never justified defaulting a stranger
to `admin`, and the two questions are separable — which is what this ADR does.

## Decision

### 1. A permission is the unit of authorization; a role is a named set of them

Routes require a **permission**, never a role. The vocabulary is fixed in code
(`hub/internal/perm`), small enough to hold in the head, and split along
the lines where damage differs:

| Permission | Covers |
|---|---|
| `flows:read` | flows, graphs, reviews, schedules, webhooks — read |
| `flows:write` | deploy a draft, edit schedules and webhooks |
| `flows:publish` | publish a flow version — what actually runs |
| `exec:read` | tasks, executions, usage, stats |
| `exec:run` | execute now, enqueue, stage a test batch |
| `secrets:read` | secret metadata; never a value (no route returns one) |
| `secrets:write` | write/delete a secret, rotate the KEK |
| `connectors:read` | registry list/resolve, EOL and reference reports |
| `connectors:publish` | publish an artifact, pin, set EOL, collect |
| `runners:read` | see the fleet and its health |
| `runners:admin` | registration tokens, delete, labels, tier |
| `gateways:read` | see gateways and routes |
| `gateways:admin` | gateways, routes, trusted proxies, adoption |
| `users:admin` | grants and roles |
| `audit:read` | the audit log |

Roles are the only thing stored, and each is a fixed set:

- **`admin`** — every permission.
- **`publisher`** — `developer`, plus `flows:publish` and `connectors:publish`.
- **`developer`** — every `*:read`, plus `flows:write` and `exec:run`.
- **`operator`** — every `*:read`, plus `exec:run`, `runners:admin` and
  `gateways:admin`.
- **`viewer`** — every `*:read`.

Read permissions are named `<area>:read` without exception, because `viewer` is
*defined* as the set of them and a permission that broke the convention would
silently escape it. A test asserts the two agree.

Two properties matter more than the exact split. `secrets:write` is separate
from everything a flow author needs, and `flows:publish` is separate from
`flows:write`: a developer can author and test without being able to promote.

The break-glass token keeps every permission. It is the recovery path, it is
configured by whoever runs the hub, and narrowing it would only produce a
deployment that cannot be recovered.

### 2. An identity gets access only if a grant says so

New table `identity_grants`: `(account_id, issuer, match_kind, match_value,
role)` where `match_kind` is one of `subject`, `email`, `group`.

On a verified token the hub looks for a grant, in this precedence:

1. `subject` matching `(issuer, sub)` — the stable identity,
2. `email` matching a **verified** email (an unverified one is not an identity),
3. `group` matching any entry of the groups claim.

The first kind that matches wins. Where several grants match within one kind —
only possible for groups — the **most privileged** role wins, because the
alternative is an operator adding a group and silently taking access away.

**No grant means no access, and no user row is written.** The API path answers
**401** — the same opaque failure every other authentication outcome gets, so
no caller can use it as an oracle for which identities are known. The browser
callback answers **403** with a message saying an administrator must grant
access, because the person is standing at a login page having already proved
who they are, and the alternative is a redirect loop that reads as a broken
hub.

Not creating the row is deliberate. A valid-but-unauthorized token is exactly
what an attacker
with a tenant-wide IdP has, and JIT-provisioning it would turn every such
request into a database write.

Groups come from a configurable claim (`SHIFT_HUB_OIDC_GROUPS_CLAIM`, default
`groups`), because IdPs disagree — Entra emits `groups` of object ids, Keycloak
and Dex emit names, Auth0 emits whatever the rule authored.

### 3. Bootstrap is explicit, and upgrade does not lock anyone out

Two seeds, both auditable:

- The **break-glass token** (`SHIFT_HUB_ADMIN_TOKEN`) already exists and already
  bypasses OIDC. It can create the first grant through `users:admin`.
- `SHIFT_HUB_BOOTSTRAP_ADMIN` — an email or `issuer|subject` — seeds one
  `admin` grant at startup **only when `identity_grants` is empty**. It is for
  declarative deployments that never want a long-lived break-glass token. Once
  any grant exists it does nothing, so leaving it set in a manifest is inert.

The migration backfills a `subject` grant for every user that already exists,
carrying their current role. An existing deployment upgrades with the same
people holding the same access, and the change is only that no *new* stranger
joins them.

`users.role`'s column default becomes `viewer`. It should now be unreachable —
every insert names a role from a grant — and it is set to the least privilege
precisely because a default that is reachable by accident must be harmless.

### 4. What this is not

It is not the central identity platform. Accounts are still one-per-deployment
in practice, grants are per-account, and there is no invitation email, no SCIM,
no per-flow or per-connector ACL, and no delegation. Those belong to the
account platform when it exists. This ADR draws the line at: authenticated is
not authorized, and admin is not one thing.

## Consequences

- 63 routes change from `a.admin(h)` to `a.can(perm.X, h)`. The wrapper still
  authenticates both credential kinds; only the check after it changes.
- The dashboard and studio must degrade on 403 rather than assume admin. A
  `GET /api/v1/me` already exists and now returns the caller's permission set,
  so the UI can hide what the caller cannot use instead of discovering it at
  the point of failure.
- A deployment whose IdP hands out logins broadly goes from "everyone is an
  admin" to "nobody has access until granted". That is a breaking change for
  anyone relying on the old behaviour, and it is the entire point.
- Tests must prove the negative: a valid OIDC subject with no grant receives no
  access and creates no row; a `viewer` cannot write a secret; a `developer`
  cannot publish. A permission system with only positive tests is a permission
  system that has never been shown to deny anything.
