package sdk

import (
	"fmt"
	"os"
	"strings"
)

// Reaching the internal network is a DEPLOYMENT capability, not a document
// setting.
//
// Every network-facing connector carries a post-DNS network guard that refuses
// loopback, link-local (including 169.254.169.254), the RFC1918/ULA private
// ranges and CGNAT, and every one of them has an `allow_local` escape hatch for
// the deployment that legitimately targets an internal system. That hatch was
// ordinary flow configuration — a boolean in a flow document — so anyone who
// could author a flow could switch off the guard for their own step and reach
// the runner's loopback services, the pod network, the Kubernetes API or the
// cloud metadata endpoint. Bounding WHO may author a flow does not fix that:
// authoring a flow is a design-time permission, and it must not silently carry
// the authority to open the runner's internal network. A connector allow/deny
// policy (ADR-0015) cannot answer it either — that is name-based and hub-wide,
// and a deployment needing the http connector at all has to permit it.
//
// The privilege therefore moves to where the trust boundary already is. The
// document still SAYS `allow_local` — it is the flow author declaring that this
// step is meant to talk to something internal — but saying it is a request, not
// a grant. The grant is SHIFT_ALLOW_LOCAL_EGRESS in the RUNNER's own
// environment, which only an operator can set, and which reaches a connector
// child solely because it is on the `connectorOwned` allowlist in
// sdk/host/env.go. A flow author has no way to put a variable there.
//
// This mirrors SHIFT_FS_ROOTS, and inverts it in the one way that matters:
// SHIFT_FS_ROOTS is a RESTRICTION whose absence makes fsconn refuse every path,
// while this is a CAPABILITY whose absence makes a connector refuse every
// document that asks for it. Both fail closed; they just fail closed from
// opposite directions.

// EnvAllowLocalEgress is the deployment-owned capability that permits
// connectors to reach local/internal network addresses (and, in the three
// connectors that conflate the two, to relax transport verification — see
// RequireLocalEgress).
//
// It is read from the connector child's own environment, which it reaches only
// via the allowlist in sdk/host/env.go. It is deliberately NOT a config field,
// NOT a flow-document key and NOT settable through SHIFT_CONNECTOR_ENV_ALLOW
// (that tier refuses every SHIFT_ name).
const EnvAllowLocalEgress = "SHIFT_ALLOW_LOCAL_EGRESS"

// LocalEgressAllowed reports whether the deployment has granted the capability.
//
// Accepted values are "1" and "true", case-insensitive, surrounding whitespace
// ignored — the two spellings an operator writes in a Compose file, a Helm
// value or a shell. Everything else is NOT a grant: unset, empty, "0", "false",
// "yes", "on", "maybe", a typo. Fail closed is the whole point, and the
// alternative — treating any non-empty value as true — turns
// `SHIFT_ALLOW_LOCAL_EGRESS=0` into a grant, which is the exact opposite of
// what the operator who wrote it meant.
func LocalEgressAllowed() bool { return localEgressGranted(os.Getenv(EnvAllowLocalEgress)) }

// localEgressGranted is the parse, split out so it can be tested without
// touching the process environment.
func localEgressGranted(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true":
		return true
	default:
		return false
	}
}

// RequireLocalEgress is the gate every connector with an `allow_local` field
// calls from its config validation, before anything dials.
//
// requested is the document's `allow_local`. When it is false there is nothing
// to grant and this returns nil regardless of the deployment: the network guard
// stays on, which is the default and always permitted.
//
// It is called at CONFIG-VALIDATION time, not in a dialer, for the same reason
// soapconn refuses plaintext basic auth at Open: an operator needs to learn that
// the deployment will not run this flow when they publish it, from an error that
// names the thing they have to change — not from a connection refused three
// hours into a scheduled run, at a layer that cannot explain itself.
//
// connector is the connector's own name, so the message keeps each connector's
// "<name>: ..." error convention. Nothing from the config or the payload is
// quoted: an error never quotes the value it rejected (CLAUDE.md, TC-036), and
// there is nothing to quote here anyway — the offending value is the constant
// `true`.
func RequireLocalEgress(connector string, requested bool) error {
	if !requested || LocalEgressAllowed() {
		return nil
	}
	return fmt.Errorf("%s: allow_local is set, but this deployment does not permit connectors to reach "+
		"local or internal network addresses. allow_local is a request from the flow, not a grant: the "+
		"capability belongs to the deployment, so an operator must set %s=1 in the runner's environment "+
		"before any flow can use it", connector, EnvAllowLocalEgress)
}
