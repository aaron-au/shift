# SHIFT deploy bundles

## `compose.dev.yml` — dev database only

Postgres for local hub development and the pgtest suite:

```sh
docker compose -f deploy/compose.dev.yml up -d
export SHIFT_TEST_PG=postgres://shift:shift-dev-only@localhost:5432/shift
```

## `compose.yml` — the "just runs" bundle (M4b exit criterion)

Everything: Postgres, Dex (OIDC), certgen, hubd (TLS), bootstrap
seeding, and a runner that only accepts registry-signed connectors.

```sh
make up          # builds the four images, then compose up
```

`images` builds `hubd`, `runnerd`, `gatewayd` and `tools`. This bundle only
runs the first two plus `tools`; the gateway is optional (ADR-0038) and has its
own walkthrough in `k8s/README.md`.

### Exit-criterion walkthrough

1. `make up` — wait for `bootstrap` to log `seed: done` and `runnerd`
   to log `registered with hub`.
2. Open https://localhost:8400 (self-signed cert — accept once).
3. **Login via OIDC**: click "Login with your identity provider" →
   Dex → `admin@example.com` / `password`.
4. The `demo` flow is already deployed + published with a `* * * * *`
   schedule. **Within a minute** a task appears in Recent tasks and
   completes — executed by the runner via a **signed** `gen` connector
   fetched from the registry (no local binaries: `SHIFT_REQUIRE_SIGNED=1`).
5. Click the task row: attempts + records in/out + per-op telemetry.
6. Exactly-once check: every scheduled task's idempotency key is
   `sched:<schedule-id>:<tick>` — re-runs of the same tick collapse.
7. The runner's own dashboard is on http://localhost:8340 — log in as
   **`shift` / `shift-dev-only`**.

### Why the runner has a password here

The runner binds `0.0.0.0:8340` in this bundle so the published port reaches
it, which also puts its control API in front of every other container on the
Compose network. That API executes supplied flows, registers webhooks and
serves capture samples, so **runnerd refuses to start** on a non-loopback
address with no `SHIFT_RUNNER_USERS` — there is no warn-and-serve mode
(TC-042). The credential in `compose.yml` is a dev default like every other
value in the file.

The k8s bundle takes the other route: `deploy/k8s/30-runner.yaml` binds
`127.0.0.1:8340` and serves public traffic anyway, because runners reach OUT
to `shift-gateway` rather than being reached (ADR-0038).

### What lives where

- `bootstrap` volume: dev CA + hub cert, KEK file, publisher private
  key, runner token + persisted runner credentials. Never bind-mounted.
- All secrets in `compose.yml`/`dex/config.yaml` are deliberately
  non-secret dev defaults (documented, same policy as compose.dev.yml).
  Deployments that leave a laptop must template their own and unset the
  break-glass `SHIFT_HUB_ADMIN_TOKEN` once OIDC login is verified.
- Production IdP: any OIDC-compliant provider — set
  `SHIFT_HUB_OIDC_ISSUER/CLIENT_ID/CLIENT_SECRET/REDIRECT_URL`.
  Provision it with its Terraform provider (e.g. `auth0/auth0`,
  `azuread`); nothing manual (standing rule).
