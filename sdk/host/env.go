package host

import (
	"maps"
	"os"
	"sort"
	"strings"

	"github.com/aaron-au/shift/sdk"
)

// The connector's environment is an ALLOWLIST.
//
// A connector is a separate process by design (ADR-0001) and the signature on
// its artifact (ADR-0011) establishes WHO published it, not what it may read.
// Inheriting the runner's environment handed every connector — including a
// third-party one an operator installed this morning — the runner's own
// secrets: SHIFT_HUB_CRED_FILE (the path to the runner's hub credential),
// SHIFT_HUB_KEK_FILE, SHIFT_HUB_ADMIN_TOKEN, SHIFT_GATEWAY_CONTROL_TOKEN,
// SHIFT_HUB_OIDC_CLIENT_SECRET, and in a single-box "just runs" deployment the
// database DSN as well. A connector needs none of them to move records.
//
// So the spawn contract is exactly what it says in CLAUDE.md — two variables,
// socket and token — plus the three tiers below, and nothing else crosses.
//
// Fail-closed in the direction that matters: a variable nobody thought about
// does not reach the child, and the failure mode is a connector that cannot
// find something and says so, not a credential that leaves quietly.

// hygiene is what any process on a normal host expects. None of it is a
// credential, and omitting it produces confusing failures far from the cause:
// no PATH breaks anything that shells out, no TZ makes a temporal connector
// silently disagree with the runner about local time, no SSL_CERT_FILE breaks
// TLS in a container with certificates in a non-default place, and no proxy
// variables break every outbound connector in a proxied network.
var hygiene = []string{
	"PATH", "HOME", "TMPDIR", "TZ", "LANG", "LC_ALL",
	"SSL_CERT_FILE", "SSL_CERT_DIR",
	"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
	"http_proxy", "https_proxy", "no_proxy",
}

// connectorOwned is the SHIFT_ vocabulary a CONNECTOR legitimately reads. It
// is a code-owned list rather than a prefix rule, because the prefix is
// exactly where the runner's secrets live — see EnvAllowExtra.
var connectorOwned = []string{
	// The fs connector's deployment root allowlist (ADR-0027). It is a
	// restriction, not a capability: without it fsconn refuses every path, so
	// dropping it fails closed but breaks a legitimate deployment.
	"SHIFT_FS_ROOTS",
	// Permission for a network connector to reach local/internal addresses —
	// loopback, link-local (169.254.169.254), RFC1918/ULA, CGNAT — and, in the
	// three connectors that conflate the two, to relax transport verification
	// (sftp host key, ftp plaintext credentials, smtp without STARTTLS). See
	// sdk.EnvAllowLocalEgress for the full reasoning.
	//
	// This one is a CAPABILITY, the mirror image of SHIFT_FS_ROOTS: without it
	// every connector REFUSES a document that sets `allow_local`, so dropping
	// it also fails closed — it just fails closed from the other direction.
	//
	// It lives in this tier rather than in the flow document because a boolean
	// an author can type is a boolean an author can grant themselves, and what
	// it grants is the runner's whole internal network — a deployment decision,
	// not a design-time one. Here only an operator with the runner's
	// environment can set it, and a deployment cannot re-open it through
	// SHIFT_CONNECTOR_ENV_ALLOW either, because that tier refuses every SHIFT_
	// name.
	"SHIFT_ALLOW_LOCAL_EGRESS",
}

// EnvAllowExtra names additional variables to pass through, comma-separated,
// read from the RUNNER's environment.
//
// It exists for ambient cloud identity: an AWS_ROLE_ARN /
// AWS_WEB_IDENTITY_TOKEN_FILE pair under IRSA, AZURE_CLIENT_ID under workload
// identity. Those are genuinely environment-borne credentials that the SDKs
// inside our connectors discover for themselves, and no config field can
// replace them.
//
// A name here may NOT begin with SHIFT_. The whole point of the allowlist is
// that the runner's own credentials stay in the runner, and a deployment that
// could re-open SHIFT_HUB_CRED_FILE by listing it would be one typo — or one
// piece of bad advice in an issue thread — away from undoing that. Connector
// -facing SHIFT_ variables belong in connectorOwned, where adding one is a
// code review.
const EnvAllowExtra = "SHIFT_CONNECTOR_ENV_ALLOW"

// childEnv builds the connector's environment from the parent's.
//
// set is applied last and unconditionally: it is the spawn contract (socket,
// token) plus anything the caller passes explicitly, which is how a caller
// hands a connector a value rather than hoping it was inherited.
func childEnv(parent []string, set map[string]string) []string {
	allow := make(map[string]bool, len(hygiene)+len(connectorOwned)+4)
	for _, k := range hygiene {
		allow[k] = true
	}
	for _, k := range connectorOwned {
		allow[k] = true
	}
	for name := range strings.SplitSeq(lookup(parent, EnvAllowExtra), ",") {
		name = strings.TrimSpace(name)
		// A SHIFT_ name is refused rather than honoured: see EnvAllowExtra.
		if name == "" || strings.HasPrefix(name, "SHIFT_") {
			continue
		}
		allow[name] = true
	}

	out := make([]string, 0, len(allow)+len(set))
	for _, kv := range parent {
		k, _, ok := strings.Cut(kv, "=")
		if ok && allow[k] {
			if _, overridden := set[k]; !overridden {
				out = append(out, kv)
			}
		}
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys) // deterministic, so a spawned command is reproducible
	for _, k := range keys {
		out = append(out, k+"="+set[k])
	}
	return out
}

// lookup returns the value of name in an environment slice.
func lookup(env []string, name string) string {
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok && k == name {
			return v
		}
	}
	return ""
}

// spawnEnv is childEnv against the real process environment, with the spawn
// contract and any caller-supplied variables applied.
func spawnEnv(socket, token string, extra map[string]string) []string {
	set := map[string]string{
		sdk.EnvSocket: socket,
		sdk.EnvToken:  token,
	}
	maps.Copy(set, extra)
	return childEnv(os.Environ(), set)
}
