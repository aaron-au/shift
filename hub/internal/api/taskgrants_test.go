package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Task grants at the HTTP edge (ADR-0055). The store tests pin the checks
// themselves; these pin that the three resolve routes actually ASK, and that
// the non-queue endpoint authorizes against a document the hub holds rather
// than against the runner's assertion.

// callGrant is call() plus the ADR-0055 capability header. grant is the raw
// `<id>.<token>` string; empty sends none, which is the "old runner" case.
func callGrant(t *testing.T, method, url, token, grant, body string, out any) int {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, rd)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if grant != "" {
		req.Header.Set("X-Shift-Task-Grant", grant)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil && resp.StatusCode < 300 {
			t.Fatalf("%s %s: decode: %v", method, url, err)
		}
	}
	return resp.StatusCode
}

// callGrantRaw is callGrant returning the exact response bytes — leak checks
// need the bytes, not a decoded field.
func callGrantRaw(t *testing.T, method, url, token, grant, body string) (string, int) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Shift-Task-Grant", grant)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw), resp.StatusCode
}

// directGrant asks the hub for a non-queue grant (ADR-0055 §3) and returns the
// header value plus the status, so a test can assert a refusal as easily as a
// grant.
func directGrant(t *testing.T, srv *httptest.Server, runnerSecret, flow string, connections, secrets []string) (string, int) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"flow_name": flow, "connection_names": connections, "secret_names": secrets,
	})
	if err != nil {
		t.Fatal(err)
	}
	var g struct{ ID, Token string }
	code := call(t, "POST", srv.URL+"/api/v1/task-grants", runnerSecret, string(body), &g)
	if code != 201 {
		return "", code
	}
	if g.ID == "" || g.Token == "" {
		t.Fatalf("grant = %+v, want both halves", g)
	}
	return g.ID + "." + g.Token, code
}

// deployDraft stores a flow version WITHOUT publishing it. The draft is the
// interesting case: ADR-0055 §3 authorizes against any stored version because
// the studio's run-now executes drafts.
func deployDraft(t *testing.T, srv *httptest.Server, name, doc string) {
	t.Helper()
	if code := call(t, "PUT", srv.URL+"/api/v1/flows/"+name, adminToken, doc, nil); code != 201 {
		t.Fatalf("deploy %s = %d, want 201", name, code)
	}
}

// The finding, at the edge. Every one of the three routes must refuse a runner
// that presents a perfectly valid credential and no grant — that is exactly
// the request a stolen runner secret makes.
func TestResolveRoutesRefuseWithoutAGrant(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/api-key", adminToken,
		`{"value":"hunter2"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	if code := putConnection(t, srv, "prod-sftp", sftpConnection); code != 201 {
		t.Fatal("setup: put connection")
	}
	secret := registerRunner(t, srv.URL, "no-grant-runner")

	for _, tc := range []struct{ name, path, body string }{
		{"secrets", "/api/v1/secrets/resolve", `{"names":["api-key"]}`},
		{"connections", "/api/v1/connections/resolve", `{"names":["prod-sftp"]}`},
		{"task-config", "/api/v1/task-config/resolve", `{"connections":["prod-sftp"],"secrets":["api-key"]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body errEnvelope
			if code := call(t, "POST", srv.URL+tc.path, secret, tc.body, &body); code != 403 {
				t.Fatalf("resolve with no grant = %d, want 403", code)
			}
			if body.Error.Code != "task_grant_required" {
				t.Fatalf("error = %+v, want the task_grant_required code", body.Error)
			}
			// An operator upgrading a fleet needs to know what to do; the
			// header name is the whole diagnosis.
			if !strings.Contains(body.Error.Message, "X-Shift-Task-Grant") {
				t.Fatalf("message = %q, want it to name the header", body.Error.Message)
			}
		})
	}

	// A malformed header is not a grant either. Each of these is a shape a
	// naive parser might wave through.
	for _, hdr := range []string{"garbage", ".", "id.", ".token", "   "} {
		if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, hdr,
			`{"names":["api-key"]}`, nil); code != 403 {
			t.Errorf("grant header %q = %d, want 403", hdr, code)
		}
	}
}

// The happy path, end to end over HTTP: a non-queue grant for a flow the hub
// holds resolves that flow's connection AND the secret only the connection
// mentions.
func TestGrantedResolveReturnsTheFlowsOwnReferences(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/sftp-pw", adminToken,
		`{"value":"hunter2"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	if code := putConnection(t, srv, "prod-sftp",
		`{"connector":"sftp","config":{"host":"h","password":{"$secret":"sftp-pw"}}}`); code != 201 {
		t.Fatal("setup: put connection")
	}
	deployDraft(t, srv, "hooked", connectionFlow("hooked", "prod-sftp"))
	secret := registerRunner(t, srv.URL, "granted-runner")

	grant, code := directGrant(t, srv, secret, "hooked", []string{"prod-sftp"}, nil)
	if code != 201 {
		t.Fatalf("task-grant = %d, want 201", code)
	}

	var out struct {
		Connections map[string]struct {
			Config json.RawMessage `json:"config"`
		} `json:"connections"`
		Secrets map[string]string `json:"secrets"`
	}
	if code := callGrant(t, "POST", srv.URL+"/api/v1/task-config/resolve", secret, grant,
		`{"connections":["prod-sftp"],"secrets":[]}`, &out); code != 200 {
		t.Fatalf("granted resolve = %d, want 200", code)
	}
	// The transitive case: the runner never named sftp-pw, and could not have.
	if out.Secrets["sftp-pw"] != "hunter2" {
		t.Fatalf("secrets = %v, want the connection's own reference resolved", out.Secrets)
	}
	// ...and the connection still travels with its reference intact.
	if !strings.Contains(string(out.Connections["prod-sftp"].Config), "$secret") {
		t.Fatal("the connection config lost its reference; substitution is runner-side")
	}

	// Single use (ADR-0055 §2): the same grant a second time is refused.
	if code := callGrant(t, "POST", srv.URL+"/api/v1/task-config/resolve", secret, grant,
		`{"connections":["prod-sftp"],"secrets":[]}`, nil); code != 403 {
		t.Fatalf("second use of one grant = %d, want 403", code)
	}
}

// ADR-0055 §3's whole point: the hub authorizes against a document IT holds.
// A runner asserting that some document it was handed locally mentions a
// secret gets nothing — otherwise the runner's own control API, which accepts
// a posted flow document, would be a secret-exfiltration API.
func TestNonQueueGrantOnlyCoversWhatAStoredFlowReferences(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	for _, name := range []string{"in-flow", "payroll-key"} {
		if code := call(t, "PUT", srv.URL+"/api/v1/secrets/"+name, adminToken,
			`{"value":"v"}`, nil); code != 201 {
			t.Fatalf("setup: put secret %s", name)
		}
	}
	deployDraft(t, srv, "held", secretFlow("held", "in-flow"))
	secret := registerRunner(t, srv.URL, "assert-runner")

	// A secret the stored flow does reference: granted.
	if _, code := directGrant(t, srv, secret, "held", nil, []string{"in-flow"}); code != 201 {
		t.Fatalf("grant for a referenced secret = %d, want 201", code)
	}
	// A real secret in the same account that the flow does not reference: no.
	var body errEnvelope
	code := call(t, "POST", srv.URL+"/api/v1/task-grants", secret,
		`{"flow_name":"held","secret_names":["payroll-key"]}`, &body)
	if code != 403 {
		t.Fatalf("grant for an unreferenced secret = %d, want 403", code)
	}
	if body.Error.Code != "reference_not_in_flow" || !strings.Contains(body.Error.Message, "payroll-key") {
		t.Fatalf("error = %+v, want the machine code and the refused name", body.Error)
	}
	// A flow the hub has never seen authorizes nothing at all.
	if _, code := directGrant(t, srv, secret, "never-deployed", nil, []string{"in-flow"}); code != 404 {
		t.Fatalf("grant for an unknown flow = %d, want 404", code)
	}
	// And the endpoint is still the runner realm.
	if _, code := directGrant(t, srv, "", "held", nil, []string{"in-flow"}); code != 401 {
		t.Fatalf("unauthenticated grant request = %d, want 401", code)
	}
}

// A grant is not bearer-transferable between runners (ADR-0055 §2). This is
// the compromised-connector case: a subprocess that scraped one grant off the
// wire must not be able to use it from anywhere else.
func TestAGrantIsRefusedForAnotherRunner(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/in-flow", adminToken,
		`{"value":"v"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	deployDraft(t, srv, "held", secretFlow("held", "in-flow"))
	owner := registerRunner(t, srv.URL, "owner")
	other := registerRunner(t, srv.URL, "other")

	grant, code := directGrant(t, srv, owner, "held", nil, []string{"in-flow"})
	if code != 201 {
		t.Fatalf("grant = %d", code)
	}
	if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", other, grant,
		`{"names":["in-flow"]}`, nil); code != 403 {
		t.Fatalf("another runner used the grant: %d, want 403", code)
	}
	// The owner's single use survived the attempt.
	if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", owner, grant,
		`{"names":["in-flow"]}`, nil); code != 200 {
		t.Fatalf("owner resolve = %d, want 200 (the theft must not have spent it)", code)
	}
}

// A refusal is a refusal: the hub must not say WHICH check failed, or the
// table can be mapped one request at a time.
func TestGrantRefusalsAreIndistinguishable(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/in-flow", adminToken,
		`{"value":"v"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	deployDraft(t, srv, "held", secretFlow("held", "in-flow"))
	secret := registerRunner(t, srv.URL, "opaque-runner")
	grant, _ := directGrant(t, srv, secret, "held", nil, []string{"in-flow"})
	id, _, _ := strings.Cut(grant, ".")

	var messages []string
	for _, hdr := range []string{
		id + ".0000000000000000000000000000000000000000000000000000000000000000", // wrong token
		"11111111-1111-4111-8111-111111111111.tok",                               // unknown grant
	} {
		var body errEnvelope
		if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, hdr,
			`{"names":["in-flow"]}`, &body); code != 403 {
			t.Fatalf("header %q = %d, want 403", hdr, code)
		}
		messages = append(messages, body.Error.Code+"|"+body.Error.Message)
	}
	if messages[0] != messages[1] {
		t.Fatalf("refusals differ (%q vs %q); that is an oracle", messages[0], messages[1])
	}
}

// Every issue and every consume is auditable (ADR-0055), and the audit row
// carries NAMES only — a grant never holds a value, and an audit trail that
// leaked one would be a second copy of the secret store.
func TestGrantIssueAndConsumeAreAudited(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/in-flow", adminToken,
		`{"value":"SUPERSECRETVALUE"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	deployDraft(t, srv, "held", secretFlow("held", "in-flow"))
	secret := registerRunner(t, srv.URL, "audit-runner")
	grant, _ := directGrant(t, srv, secret, "held", nil, []string{"in-flow"})
	if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, grant,
		`{"names":["in-flow"]}`, nil); code != 200 {
		t.Fatal("granted resolve failed")
	}
	// A refusal is recorded too — the refusals are the interesting rows.
	if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, grant,
		`{"names":["in-flow"]}`, nil); code != 403 {
		t.Fatal("replay was not refused")
	}

	var log struct {
		Audit []struct {
			Action string          `json:"action"`
			Detail json.RawMessage `json:"detail"`
		} `json:"audit"`
	}
	if code := call(t, "GET", srv.URL+"/api/v1/audit?action=task_grant.&limit=100",
		adminToken, "", &log); code != 200 {
		t.Fatalf("audit = %d", code)
	}
	seen := map[string]bool{}
	for _, e := range log.Audit {
		seen[e.Action] = true
		if bytes.Contains(e.Detail, []byte("SUPERSECRETVALUE")) {
			t.Fatalf("audit detail carried a secret VALUE: %s", e.Detail)
		}
	}
	for _, want := range []string{"task_grant.issue", "task_grant.consume", "task_grant.denied"} {
		if !seen[want] {
			t.Errorf("audit has no %s row; found %v", want, seen)
		}
	}
}

// secretFlow is a minimal document referencing one secret.
func secretFlow(name, secret string) string {
	return `{"name":"` + name + `",
	  "source":{"connector":"gen","action":"gen","config":{"records":1,"auth":{"$secret":"` + secret + `"}}},
	  "sink":{"connector":"gen","action":"discard"}}`
}

// connectionFlow is a minimal document using one connection.
func connectionFlow(name, conn string) string {
	return `{"name":"` + name + `",
	  "source":{"connector":"sftp","action":"get","connection":"` + conn + `","config":{"path":"/in"}},
	  "sink":{"connector":"gen","action":"discard"}}`
}
