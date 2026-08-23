package host

// The connector environment is an allowlist. These cases pin the three things
// that make it worth having: the runner's secrets do not cross, the variables
// a connector legitimately needs do, and a deployment cannot re-open the first
// set through the configuration hole provided for the second.

import (
	"slices"
	"strings"
	"testing"

	"github.com/aaron-au/shift/sdk"
)

// runnerSecrets are real variable names the runner or a co-located hub is
// configured with. Every one of them used to reach every connector, because
// the child was spawned with os.Environ().
var runnerSecrets = []string{
	"SHIFT_HUB_CRED_FILE=/var/lib/shift/runner.cred",
	"SHIFT_HUB_KEK_FILE=/etc/shift/kek",
	"SHIFT_HUB_ADMIN_TOKEN=admin-token-value",
	"SHIFT_HUB_REG_TOKEN=registration-token-value",
	"SHIFT_GATEWAY_CONTROL_TOKEN=gateway-control-token",
	"SHIFT_HUB_OIDC_CLIENT_SECRET=oidc-client-secret",
	"SHIFT_HUB_DB=postgres://shift:hunter2@db/shift",
	"AWS_SECRET_ACCESS_KEY=unrelated-but-still-not-ours",
}

func envMap(t *testing.T, env []string) map[string]string {
	t.Helper()
	m := make(map[string]string, len(env))
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("malformed environment entry %q", kv)
		}
		m[k] = v
	}
	return m
}

func TestTheRunnersSecretsDoNotReachAConnector(t *testing.T) {
	parent := append([]string{"PATH=/usr/bin", "HOME=/home/shift"}, runnerSecrets...)
	got := envMap(t, childEnv(parent, map[string]string{sdk.EnvSocket: "/tmp/s", sdk.EnvToken: "tok"}))

	for _, kv := range runnerSecrets {
		name, value, _ := strings.Cut(kv, "=")
		if _, ok := got[name]; ok {
			t.Errorf("%s reached the connector; a signature says who published a "+
				"connector, not what it may read", name)
		}
		// Also by value: a variable renamed on the way through would be just
		// as bad as one passed straight on.
		for k, v := range got {
			if v == value {
				t.Errorf("the value of %s reached the connector as %s", name, k)
			}
		}
	}
}

func TestTheSpawnContractAndHygieneDoCross(t *testing.T) {
	parent := []string{
		"PATH=/usr/bin", "HOME=/home/shift", "TZ=UTC",
		"HTTPS_PROXY=http://proxy:3128", "SSL_CERT_FILE=/etc/ssl/custom.pem",
		"SHIFT_FS_ROOTS=/srv/incoming", // a connector's own deployment jail
	}
	got := envMap(t, childEnv(parent, map[string]string{sdk.EnvSocket: "/tmp/s", sdk.EnvToken: "tok"}))

	for _, want := range []string{
		"PATH", "HOME", "TZ", "HTTPS_PROXY", "SSL_CERT_FILE", "SHIFT_FS_ROOTS",
		sdk.EnvSocket, sdk.EnvToken,
	} {
		if _, ok := got[want]; !ok {
			t.Errorf("%s did not reach the connector", want)
		}
	}
	if got[sdk.EnvSocket] != "/tmp/s" || got[sdk.EnvToken] != "tok" {
		t.Errorf("spawn contract mangled: %v", got)
	}
	// SHIFT_FS_ROOTS is the case worth stating plainly: dropping it would fail
	// CLOSED (fsconn then refuses every path), so its absence would look like
	// a connector bug rather than an environment change.
	if got["SHIFT_FS_ROOTS"] != "/srv/incoming" {
		t.Errorf("fs roots = %q, want the deployment jail intact", got["SHIFT_FS_ROOTS"])
	}
}

// The internal-network capability is DEPLOYMENT-owned (sdk.EnvAllowLocalEgress),
// and this allowlist is the only path it has into a connector. Two halves, and
// both matter: if the grant did not cross, every legitimate self-hosted
// deployment would break at configuration time with an error about an
// environment variable it had already set; if any SHIFT_ variable crossed
// merely because it starts with SHIFT_, the tier would be a prefix rule and the
// runner's credentials would be back on the far side of it.
func TestTheLocalEgressCapabilityCrossesAndNothingElseDoesByPrefix(t *testing.T) {
	parent := []string{
		"PATH=/usr/bin",
		sdk.EnvAllowLocalEgress + "=1",
		// A SHIFT_ name that is NOT on connectorOwned. It is not a secret and
		// not dangerous; it is here to prove the tier is a list of names, not
		// "anything spelled SHIFT_".
		"SHIFT_RUNNER_NAME=runner-a",
	}
	got := envMap(t, childEnv(parent, map[string]string{sdk.EnvSocket: "/tmp/s", sdk.EnvToken: "tok"}))

	if got[sdk.EnvAllowLocalEgress] != "1" {
		t.Errorf("%s = %q, want the deployment's grant to reach the connector; without it every "+
			"connector refuses allow_local and a legitimate on-prem deployment cannot run",
			sdk.EnvAllowLocalEgress, got[sdk.EnvAllowLocalEgress])
	}
	if _, ok := got["SHIFT_RUNNER_NAME"]; ok {
		t.Error("an unlisted SHIFT_ variable crossed; connectorOwned is a reviewed list of names, " +
			"and a prefix rule here is how the runner's credentials get back out")
	}
}

func TestADeploymentCanAllowAmbientCloudIdentity(t *testing.T) {
	parent := []string{
		EnvAllowExtra + "=AWS_ROLE_ARN, AWS_WEB_IDENTITY_TOKEN_FILE ,AZURE_CLIENT_ID",
		"AWS_ROLE_ARN=arn:aws:iam::1:role/shift",
		"AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/secrets/token",
		"AZURE_CLIENT_ID=00000000-0000-0000-0000-000000000000",
		"AWS_SECRET_ACCESS_KEY=not-listed",
	}
	got := envMap(t, childEnv(parent, nil))

	for _, want := range []string{"AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AZURE_CLIENT_ID"} {
		if _, ok := got[want]; !ok {
			t.Errorf("%s was not passed through despite being allowed", want)
		}
	}
	if _, ok := got["AWS_SECRET_ACCESS_KEY"]; ok {
		t.Error("an unlisted variable crossed; the list is an allowlist, not a hint")
	}
	if _, ok := got[EnvAllowExtra]; ok {
		t.Error("the allowlist variable itself crossed; it is the runner's configuration")
	}
}

// The hole exists for ambient identity and must not be a way back to the
// runner's credentials — which is the whole point of the allowlist.
func TestTheAllowListCannotReopenTheRunnersSecrets(t *testing.T) {
	parent := []string{
		EnvAllowExtra + "=SHIFT_HUB_CRED_FILE,SHIFT_HUB_KEK_FILE,PATH",
		"SHIFT_HUB_CRED_FILE=/var/lib/shift/runner.cred",
		"SHIFT_HUB_KEK_FILE=/etc/shift/kek",
		"PATH=/usr/bin",
	}
	got := envMap(t, childEnv(parent, nil))

	if _, ok := got["SHIFT_HUB_CRED_FILE"]; ok {
		t.Error("a SHIFT_ name listed in the allowlist was honoured; one typo would " +
			"then hand a connector the runner's hub credential")
	}
	if _, ok := got["SHIFT_HUB_KEK_FILE"]; ok {
		t.Error("a SHIFT_ name listed in the allowlist was honoured")
	}
	// The rest of the list still works: the refusal is per-name, not a
	// silent discard of the whole setting.
	if _, ok := got["PATH"]; !ok {
		t.Error("a refused SHIFT_ entry discarded the rest of the allowlist")
	}
}

func TestExplicitEnvOverridesTheInheritedValue(t *testing.T) {
	parent := []string{"PATH=/usr/bin", "TZ=Australia/Sydney"}
	got := envMap(t, childEnv(parent, map[string]string{"TZ": "UTC"}))
	if got["TZ"] != "UTC" {
		t.Errorf("TZ = %q, want the explicitly passed value", got["TZ"])
	}
	if n := strings.Count(strings.Join(childEnv(parent, map[string]string{"TZ": "UTC"}), " "), "TZ="); n != 1 {
		t.Errorf("TZ appears %d times; a duplicated variable is resolved by the OS, not by us", n)
	}
}

func TestTheChildEnvironmentIsDeterministic(t *testing.T) {
	parent := []string{"PATH=/usr/bin", "HOME=/home/shift"}
	set := map[string]string{"B": "2", "A": "1", sdk.EnvToken: "tok"}
	first := childEnv(parent, set)
	for range 20 {
		if !slices.Equal(childEnv(parent, set), first) {
			t.Fatal("childEnv is order-unstable; a spawned command should be reproducible")
		}
	}
}
