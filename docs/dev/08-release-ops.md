# Release & operations (issue #9)

How a SHIFT release is cut and run. Complements the ADR-0006 amendment (the
release/scheduled **supply-chain tier**, `.github/workflows/supply-chain.yml`)
and the Postgres hardening in [06-hub.md](06-hub.md) (issue #8).

## Release checklist

Run in order; each is a gate, not a suggestion.

1. **Green gate on `main`** — `make check` passes in CI (the identical
   correctness/security gate, ADR-0006).
2. **Supply-chain tier** — trigger `supply-chain.yml` by **workflow_dispatch**
   (it has no tag trigger — see [Pinning](#pinning-actions-tools-and-images))
   and green-light its jobs: proto-drift (still carries a pin-protoc TODO),
   Trivy image scan, hadolint, CodeQL.
3. **Refresh the base-image digests** — `deploy/docker/Dockerfile` is already
   digest-pinned; confirm the pins are current and deliberate, and refresh them
   if the release is meant to pick up a newer base (see below). Tags are
   mutable; a release must be reproducible.
4. **Build + tag images** — `make images VERSION=<semver>`; tag immutably (the
   semver, not `latest`).
5. **SBOM + signing** — generate an SBOM per image and sign the artifacts
   (release-tier jobs, once enabled). Publish checksums.
6. **Staging deploy** — deploy the exact images to staging (below), run the
   smoke checks, watch `/metrics` + logs for one cycle.
7. **Promote** — deploy the same digests to production. Never rebuild between
   staging and prod; promote the artifact that was tested.

## Pinning: actions, tools and images

One rule, three places: **anything the build or the gate executes is named by a
digest or a version, never by a moving ref.** A tag can be repointed by whoever
owns it, `@master` is repointed by every merge, and `@latest` is repointed by
whoever publishes next — none of them describe what will actually run. This
matters most in CI, where the thing that runs holds the repository's token.

### Workflow actions — full commit SHA

Every `uses:` in `.github/workflows/` is a 40-hex commit SHA plus a `# vX.Y.Z`
comment. The SHA is the security property; the comment is the maintenance one
(a bare SHA gives nobody a way to notice the pin is two years stale).

`scripts/check-action-pins.sh` enforces this in `make check` (the `actions`
target, next to actionlint) and rejects a branch or tag ref by file and line. It
self-tests on every run against a fixture of planted mutable refs, so a
refactor that quietly breaks the detector fails the gate instead of passing it.
It also requires `docker://` images to carry an `@sha256:` digest, and treats a
repo-local `./...` action as already pinned by the checkout.

To resolve or refresh a pin, dereference the tag to a commit:

```
curl -s https://api.github.com/repos/<owner>/<repo>/git/ref/tags/<tag>
# object.type == "commit" -> object.sha is the pin
# object.type == "tag"    -> annotated; dereference it:
curl -s https://api.github.com/repos/<owner>/<repo>/git/tags/<object.sha>   # -> .object.sha
```

Pin the latest **stable** release tag (not a prerelease, not a floating major
like `v4`). Current pins, resolved 2026-08-23:

| Action | Version | Notes |
|---|---|---|
| `actions/checkout` | v7.0.0 | |
| `actions/setup-go` | v7.0.0 | |
| `actions/upload-artifact` | v4.6.2 | |
| `actions/download-artifact` | v4.3.0 | |
| `aquasecurity/trivy-action` | v0.36.0 | supply-chain tier |
| `hadolint/hadolint-action` | v3.4.0 | supply-chain tier |
| `github/codeql-action` (`init`, `analyze`) | v4.37.8 | supply-chain tier; both steps share one SHA |

`supply-chain.yml` is **workflow_dispatch only**. Its `push: tags: ["v*"]`
trigger was removed: the jobs are still stubs (proto-drift needs a pinned
protoc, CodeQL needs validating against the `go.work` layout), and a stub does
not get to run itself on a release tag. Re-add the trigger as the last step,
once each job has been green under dispatch.

### Gate tools — pinned versions

The tools that decide whether a change is safe are not fetched from a moving
target. Versions live in the `env:` block of `.github/workflows/ci.yml` and in
the matching variables at the top of the `Makefile`; **change both together**,
or local `make check` and CI stop being the same gate (ADR-0006's whole claim).

| Tool | Version | Installed by |
|---|---|---|
| `govulncheck` (`golang.org/x/vuln`) | v1.7.0 | `go install …@$(GOVULNCHECK_VERSION)` |
| `actionlint` | v1.7.7 | `go install …@$(ACTIONLINT_VERSION)` |
| `gitleaks` | v8.30.1 | `go install …@$(GITLEAKS_VERSION)` |
| `golangci-lint` | v2.12.2 | `install.sh` fetched **from the version tag**, not `HEAD` |
| `benchstat` (`golang.org/x/perf`) | v0.0.0-20260819171926-ebcb4798430d | `x/perf` publishes no semver tags; the pseudo-version is the pin |

**The Go toolchain is one of these tools, and it is the one that drifts
silently.** `go.work`'s `toolchain` directive pins the patch release; CI asks
for `1.26.x` and therefore always resolves the newest. That asymmetry is how a
stdlib CVE reaches `make vuln` locally and nowhere else: on 2026-08-23 the pin
sat at `go1.26.5` while `GO-2026-6088` — an `encoding/xml` recursion-depth
fault, reachable from `engine/format/xmlf/reader.go`, which parses untrusted
payload — had been fixed in `go1.26.6`. Bumping the directive cleared it.

When `make vuln` reports a **stdlib** finding, the fix is a toolchain bump, not
a suppression. Raise `toolchain` in `go.work`, re-run `make vuln`, and leave the
`go` directive in each `go.mod` alone — that is the language version the modules
require, not the compiler used to build them.

### Base images — digest

`deploy/docker/Dockerfile` — the file that builds what SHIFT actually ships —
pins every `FROM` by digest, keeping the tag in the reference for readability
(Docker resolves the digest and ignores the tag, so the tag cannot lie). Without
this, step 2's Trivy scan is a statement about whatever the tag pointed at that
morning rather than about the released image.

Resolve or refresh with either:

```
crane digest golang:1.26-alpine
docker buildx imagetools inspect gcr.io/distroless/static-debian12:nonroot
```

then write `golang:1.26-alpine@sha256:<digest>`. Refresh deliberately, as a
reviewed diff — a base-image bump is a dependency change, and the release-tier
Trivy scan is what says whether the new one is better.

Current pins, resolved 2026-08-23:

| Image | Digest |
|---|---|
| `golang:1.26-alpine` | `sha256:28d89ee9cc0ff9fec75c82ca201e6bf7fdf9a679d4b7b24dfa04f2bb766bb468` |
| `gcr.io/distroless/static-debian12:nonroot` | `sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab` |
| `alpine:3.22` | `sha256:14358309a308569c32bdc37e2e0e9694be33a9d99e68afb0f5ff33cc1f695dce` |

**Still tag-pinned, deliberately:** `deploy/compose*.yml`, `deploy/k8s/*.yaml`
and the `postgres:18-alpine` CI service. Those are dev/demo stacks and a test
service — nothing there is distributed, and a digest per environment file is
refresh burden without a supply-chain gain. A production deployment pins its
own digests, including `postgres:18-alpine` and `dexidp/dex:v2.44.0`, at step 7
(promote the digests that were tested; never re-resolve a tag between staging
and prod).

## Staging

Staging is the production compose stack (`deploy/compose.yml`) pointed at a
staging Postgres and IdP, running the release's pinned images. Smoke checks:

- `GET /healthz` and `/readyz` on hubd; `/healthz` on runnerd.
- Deploy → publish → execute a trivial flow; confirm it reaches `completed`.
- Register a runner; confirm it leases and heartbeats.
- Scrape `/metrics`; confirm `shift_hub_http_requests_total` and the queue
  gauges move.

## Rollback

- **Code/images**: redeploy the previous release's pinned digests. Images are
  immutable, so rollback is a re-point, not a rebuild.
- **Schema**: migrations are forward-only. Safe rollback depends on
  **expand/contract** discipline (06-hub.md #8): because release N only *adds*
  and N+1 only *drops* after nothing reads the old shape, rolling back code from
  N+1 to N still finds a compatible schema. Never ship a migration that a
  one-version rollback can't tolerate.

## Backup / restore

Operators run base backups + WAL archiving on the hub Postgres. **A backup is
not proven until a restore is tested** — schedule a periodic restore drill into
a scratch instance and verify the hub boots + migrates against it. The hub is
the availability keystone (ADR-0002); everything durable lives there.

## Incident basics

- **Metrics**: `/metrics` on hubd and runnerd (ADR-0020) — queue depth, oldest
  queued age, runner liveness, per-route HTTP latency/status (#7),
  rate-limit rejections.
- **Logs** (ADR-0046): all three binaries emit structured records on **stdout**
  — JSON off a terminal, text on one, `SHIFT_LOG_FORMAT` / `SHIFT_LOG_LEVEL`
  override. Every record carries `component` and `version`; lifecycle records
  carry a stable `event`, so triage is a filter and not a grep:

  ```
  docker compose logs --no-log-prefix runnerd | jq 'select(.event=="task.failed")'
  docker compose logs --no-log-prefix runnerd | jq 'select(.event|startswith("runner.cert"))'
  ```

  The ones worth alerting on: `runner.cert.renew_failed` (ERROR inside the last
  hour before expiry — a fleet goes quiet if this is ignored),
  `runner.control.unauthenticated` (now a **startup refusal**, not a warning —
  the process exits, so this pairs with a runner that never comes up: the fix is
  `SHIFT_RUNNER_USERS` or a loopback `SHIFT_LISTEN`, TC-042),
  `hub.runner_mtls.unreachable`,
  `task.result_discarded`. Each request also carries a correlation id
  (`X-Request-Id`, on the access line as `request`) — filter it to follow one
  request (#7).
- **Runner loss**: a dead runner's task re-dispatches on lease expiry, or fails
  terminally for an `at_most_once` flow (06-hub.md #11); no operator action for
  the common case.

> This runbook is the starting point. Deepen the incident procedures (paging,
> severity levels, comms) as the deployment surface grows.
