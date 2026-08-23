# Stream B: connection security

Branch: `feat/gateway-and-supply-chain` off main after Phase 0. Touches `gateway/`, `hub/internal/{api,store,gwsync,gwpush}`, `.github/workflows`. No engine overlap.

Standing rules that bind this stream:

- Gateway is stdlib-only by depguard, and that is a security property (the one box in a DMZ). Shared logic arrives as a verbatim copy plus a drift conformance test, the established leaktest/shiftlog pattern, never an import.
- Hub and gateway hold mirror config types with `DisallowUnknownFields`; a field added on one side without the other breaks the golden-config test, by design. Config changes land on both sides in the same commit.
- No secret or token in any log line. New hub routes need a `hub/internal/perm` permission and must appear in the routesweep (TC-012).

## B5: retire the deprecated gateway paths [S] [CORE]

Do first. Deletions conflict least when fresh.
Refs: `docs/dev/09-gateway.md`, "Retire the superseded paths". The hub adoption path (`/pair`, `/adopt`, `/config`) is proven in deploy/k8s; the hand-placed `-identity` bundle is deprecated and unused. `SHIFT_GATEWAY_CONTROL_TOKEN` survives only as a loopback affordance.
Files: `gateway/cmd/gatewayd`, `gateway/internal/{config,identity}`, docs.

Exit: `-identity`/`-config` flags removed, control-token path loopback-only or gone, deploy/k8s walkthrough still green, 09-gateway.md updated.

## B1: hub-generated install material [M] [CORE]

Refs: issue #95, `docs/dev/09-gateway.md` not-built list, `deploy/k8s/README.md` stage 2 (the manual curl loop plus hand-built Secret, the last install step that moves a credential between namespaces by hand).
Files: `hub/internal/api/gateways.go` plus a new install handler, `hub/internal/store/gateways.go`, templates derived from `deploy/k8s/` and `deploy/compose.yml`.

Work: `GET /api/v1/gateways/{id}/install?format=k8s|compose|env` emitting the manifest plus a one-time install token. The route mints a credential, so its permission is admin-adjacent (new `gateways:` permission in `hub/internal/perm`). Register it in the routesweep or TC-012 fails. The token is single-use, burned on first pairing, and never logged.

Exit: deploy/k8s stage 2 walkthrough collapses to one curl. Route swept with the error envelope. Register row: install material contains a token that is burned on first use, with a test that fails if a second use succeeds.

## B2: gateway rate limiting [M] [CORE]

Runs parallel with B1.
Refs: `docs/dev/09-gateway.md:116` ("rate limiting is not built"), ADR-0021 token bucket at `runner/internal/ratelimit`, ADR-0038 open question on per-replica vs coordinated.
Files: new `gateway/internal/ratelimit/` (verbatim copy plus drift conformance test), `gateway/internal/ingress/ingress.go`, `gateway/internal/config`, hub mirror config type plus `gwpush`.

Decision, recorded here: per-replica for v1. Coordinated limiting needs shared state the gateway is forbidden to hold (no DB, no queue). Annotate ADR-0038's open question as resolved-for-v1.

Exit: over-limit callers get 429 in the standard error envelope. Limits ride hub-pushed config, golden test updated on both sides. Gateway bench (`docs/bench-gateway.md` harness) shows no p50 regression. Register row appended.

## B3: HMAC provider signatures on ingress [M] [STRETCH]

Depends on: B2 (same ingress auth files).
Refs: 09-gateway.md not-built list.
Files: `gateway/internal/ingress`, config mirror both sides.

Exit: HMAC verification fail-closed with a timestamp window. Tests: wrong key, replayed timestamp, clock skew at the window edge. Conformance on the config mirror.

## B4: ADR-0045 trust-is-configuration, first leg [L] [STRETCH]

Refs: ADR-0045 (designed, build pending), ADR-0044 §3 third leg, ADR-0034 connections.
Sliced deliberately: connection-carried CA trust for one connector family (http or db) end to end. Hub connections model field, runner `bind` merge, connector config. The other nine connectors follow next sprint once the shape is proven.

Exit: the chosen connector validates a server certificate against a connection-configured CA and fails closed on mismatch, with a test. Register row appended.

## B6: supply chain, green the tier then SBOM and signing [M-L] [STRETCH]

Refs: `.github/workflows/supply-chain.yml` (dispatch-only, tag trigger commented out), `docs/dev/08-release-ops.md` (pin-protoc TODO, release-tier jobs not wired), threat-model open gaps. Cite the docs, not issue #9, which is closed.

Order: (1) make the existing dispatch jobs green and fix pin-protoc; (2) re-enable the tag trigger; (3) SBOM generation plus cosign image signing in the release workflow. Every action SHA-pinned, `scripts/check-action-pins.sh` enforces it.

Exit per sub-step; (3) is the stretch tail and can slip.

## B7: downgrade-refusal test [S] [STRETCH]

Refs: ADR-0047, `runner/internal/connstore`, `pkg/consign`. Fail-closed signature verification is tested; refusal of an older but validly signed version is not.

Exit: a test proving the pin refuses a downgrade, or a documented decision in the ADR that downgrade is legal and where the boundary sits. Either way, a register row.

## Within-stream order

B5 first. Then B1 and B2 in parallel. B3 after B2. B4, B6, B7 as capacity allows.
