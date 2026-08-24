package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// Task grants at the HTTP edge (ADR-0055). The store tests pin the checks
// themselves; these pin that the three resolve routes actually ASK, and that
// the non-queue path authorizes against work the hub ASSIGNED rather than
// against a flow name the runner chose.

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

// openIntent declares a non-queue execution (ADR-0055 §3) and returns the
// invocation id plus the status, so a test can assert a refusal as easily as an
// authorization.
func openIntent(t *testing.T, srv *httptest.Server, runnerSecret, flow string) (string, int) {
	t.Helper()
	id := "11111111-2222-4333-8444-" + fmt.Sprintf("%012d", nextInvocation())
	var in struct {
		ID      string `json:"id"`
		Version int    `json:"version"`
	}
	code := call(t, "POST", srv.URL+"/api/v1/executions/intent", runnerSecret,
		`{"id":"`+id+`","flow_name":"`+flow+`"}`, &in)
	if code != 201 {
		return "", code
	}
	if in.ID != id {
		t.Fatalf("intent = %+v, want the invocation id echoed", in)
	}
	return id, code
}

var invocationSeq atomic.Int64

func nextInvocation() int64 { return invocationSeq.Add(1) }

// directGrant runs the whole non-queue handshake — declare the execution, then
// spend the intent — and returns the grant header value plus the status of
// whichever step refused.
func directGrant(t *testing.T, srv *httptest.Server, runnerSecret, flow string, connections, secrets []string) (string, int) {
	t.Helper()
	id, code := openIntent(t, srv, runnerSecret, flow)
	if code != 201 {
		return "", code
	}
	return grantForIntent(t, srv, runnerSecret, id, connections, secrets)
}

// grantForIntent spends an already-open intent.
func grantForIntent(t *testing.T, srv *httptest.Server, runnerSecret, intentID string, connections, secrets []string) (string, int) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"execution_id": intentID, "connection_names": connections, "secret_names": secrets,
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

// deployDraft stores a flow version WITHOUT publishing it. A draft is now
// unreachable from the non-queue path entirely (ADR-0055 §3 revised) — which
// is what several tests below are about.
func deployDraft(t *testing.T, srv *httptest.Server, name, doc string) {
	t.Helper()
	if code := call(t, "PUT", srv.URL+"/api/v1/flows/"+name, adminToken, doc, nil); code != 201 {
		t.Fatalf("deploy %s = %d, want 201", name, code)
	}
}

// deployPublishExpose is the full setup a non-queue execution needs: a stored
// flow, a PUBLISHED version of it, and an enabled webhook that makes the hub
// hand it to runners. Any one of the three missing means no intent.
func deployPublishExpose(t *testing.T, srv *httptest.Server, name, doc string) int {
	t.Helper()
	version := publishFlowDoc(t, srv, name, doc)
	if code := call(t, "PUT", srv.URL+"/api/v1/webhooks/hook-"+name, adminToken,
		`{"flow_name":"`+name+`"}`, nil); code != 200 {
		t.Fatalf("expose %s = %d, want 200", name, code)
	}
	return version
}

// deployPublish stores and publishes, without exposing. A published flow
// nobody can trigger is still not assigned to anyone.
func publishFlowDoc(t *testing.T, srv *httptest.Server, name, doc string) int {
	t.Helper()
	var dep struct {
		Version int `json:"version"`
	}
	if code := call(t, "PUT", srv.URL+"/api/v1/flows/"+name, adminToken, doc, &dep); code != 201 {
		t.Fatalf("deploy %s = %d, want 201", name, code)
	}
	if code := call(t, "POST",
		fmt.Sprintf("%s/api/v1/flows/%s/versions/%d/publish", srv.URL, name, dep.Version),
		adminToken, "", nil); code != 200 {
		t.Fatalf("publish %s = %d, want 200", name, code)
	}
	return dep.Version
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
	deployPublishExpose(t, srv, "hooked", connectionFlow("hooked", "prod-sftp"))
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

// THE REGRESSION FOR FINDING A (2026-08-23 review).
//
// A runner may not obtain a grant for a flow it was never assigned. Before
// this, POST /api/v1/task-grants took a runner-chosen flow_name and authorized
// it against the union of every stored version under it — so one compromised
// runner credential minted capabilities for every secret in the tenant that any
// flow happened to mention, repeatedly, with no execution attached.
//
// "payroll" here is a real, published flow with a real secret in it. The only
// thing the runner lacks is an assignment: no webhook exposes it and no gateway
// route points at it. That must be enough to refuse, AND the secret's value must
// not appear anywhere in what the runner gets back.
func TestARunnerCannotObtainAGrantForAFlowItWasNotAssigned(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	const payrollValue = "PAYROLL-PLAINTEXT-0001"
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/payroll-key", adminToken,
		`{"value":"`+payrollValue+`"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	// Published, deployed, real — and exposed to nobody.
	publishFlowDoc(t, srv, "payroll", secretFlow("payroll", "payroll-key"))
	// A second flow this runner IS assigned, so the refusal below is about the
	// assignment and not about the runner, the account, or the endpoint.
	deployPublishExpose(t, srv, "hooked", secretFlow("hooked", "payroll-key"))
	secret := registerRunner(t, srv.URL, "unassigned-runner")

	var body errEnvelope
	code := call(t, "POST", srv.URL+"/api/v1/executions/intent", secret,
		`{"id":"aaaaaaaa-0000-4000-8000-000000000001","flow_name":"payroll"}`, &body)
	if code != 403 {
		t.Fatalf("intent for an unassigned flow = %d, want 403", code)
	}
	if body.Error.Code != "flow_not_assigned" {
		t.Fatalf("error = %+v, want the flow_not_assigned code", body.Error)
	}

	// No intent means no grant: spending the id it tried to declare must fail
	// too, so a runner cannot skip the refused step and go straight to the
	// capability.
	if _, code := grantForIntent(t, srv, secret,
		"aaaaaaaa-0000-4000-8000-000000000001", nil, []string{"payroll-key"}); code != 403 {
		t.Fatalf("grant from a refused intent = %d, want 403", code)
	}

	// And the value never came back on any of it. This is the assertion that
	// makes the test about the secret rather than about a status code: a future
	// change that "helpfully" returned the flow's config would fail here.
	raw, _ := callGrantRaw(t, "POST", srv.URL+"/api/v1/executions/intent", secret, "",
		`{"id":"aaaaaaaa-0000-4000-8000-000000000002","flow_name":"payroll"}`)
	if strings.Contains(raw, payrollValue) {
		t.Fatalf("the refusal carried the secret value: %s", raw)
	}
	// The runner's assigned flow references the SAME secret, so the account and
	// the credential were never the obstacle — only the assignment was.
	if _, code := directGrant(t, srv, secret, "hooked", nil, []string{"payroll-key"}); code != 201 {
		t.Fatalf("grant for the ASSIGNED flow = %d, want 201; the test is measuring the wrong thing", code)
	}
	// And the endpoint is still the runner realm.
	if code := call(t, "POST", srv.URL+"/api/v1/executions/intent", "",
		`{"id":"aaaaaaaa-0000-4000-8000-000000000003","flow_name":"hooked"}`, nil); code != 401 {
		t.Fatalf("unauthenticated intent = %d, want 401", code)
	}
}

// THE REGRESSION FOR THE DRAFT ESCALATION (2026-08-23 review).
//
// A developer holds flows:write, which is enough to write a connection and
// deploy a draft — and the old rule authorized against ANY stored version. So
// adding {"$secret":"payroll-key"} to an unpublished draft handed every runner
// in the tenant authority over that secret, with ADR-0054's publish separation
// doing nothing about it.
//
// The intent pins the PUBLISHED version, so a reference that lives only in a
// draft is unreachable no matter who asks.
func TestADraftReferenceIsNotObtainableByAnyRunner(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	const payrollValue = "PAYROLL-PLAINTEXT-0002"
	srv := secretsServer(t)
	for name, value := range map[string]string{"in-flow": "v", "payroll-key": payrollValue} {
		if code := call(t, "PUT", srv.URL+"/api/v1/secrets/"+name, adminToken,
			`{"value":"`+value+`"}`, nil); code != 201 {
			t.Fatalf("setup: put secret %s", name)
		}
	}
	// v1 is published and exposed; it references in-flow only.
	deployPublishExpose(t, srv, "held", secretFlow("held", "in-flow"))
	// The escalation attempt: a draft v2 that reaches for payroll-key.
	deployDraft(t, srv, "held", secretFlow("held", "payroll-key"))

	secret := registerRunner(t, srv.URL, "draft-runner")
	id, code := openIntent(t, srv, secret, "held")
	if code != 201 {
		t.Fatalf("intent for the exposed flow = %d, want 201", code)
	}
	// The draft's reference is refused even though a stored version carries it.
	var body errEnvelope
	if code := call(t, "POST", srv.URL+"/api/v1/task-grants", secret,
		`{"execution_id":"`+id+`","secret_names":["payroll-key"]}`, &body); code != 403 {
		t.Fatalf("grant for a draft-only reference = %d, want 403", code)
	}
	if body.Error.Code != "task_grant_denied" {
		t.Fatalf("error = %+v, want task_grant_denied", body.Error)
	}
	// The refusal did not leak the value it was protecting.
	raw, _ := callGrantRaw(t, "POST", srv.URL+"/api/v1/task-grants", secret, "",
		`{"execution_id":"`+id+`","secret_names":["payroll-key"]}`)
	if strings.Contains(raw, payrollValue) {
		t.Fatalf("the refusal carried the secret value: %s", raw)
	}

	// The PUBLISHED version's own reference still resolves, so the refusal
	// above was about the version and not about the flow being broken.
	grant, code := directGrant(t, srv, secret, "held", nil, []string{"in-flow"})
	if code != 201 {
		t.Fatalf("grant for the published reference = %d, want 201", code)
	}
	var out struct {
		Secrets map[string]string `json:"secrets"`
	}
	if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, grant,
		`{"names":["in-flow"]}`, &out); code != 200 || out.Secrets["in-flow"] != "v" {
		t.Fatalf("published-reference resolve = %d %v", code, out.Secrets)
	}
}

// An intent is single-use, belongs to one runner, and cannot be re-declared.
func TestExecutionIntentIsSingleUseAndRunnerBound(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	srv := secretsServer(t)
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/in-flow", adminToken,
		`{"value":"v"}`, nil); code != 201 {
		t.Fatal("setup: put secret")
	}
	deployPublishExpose(t, srv, "held", secretFlow("held", "in-flow"))
	owner := registerRunner(t, srv.URL, "intent-owner")
	thief := registerRunner(t, srv.URL, "intent-thief")

	id, code := openIntent(t, srv, owner, "held")
	if code != 201 {
		t.Fatalf("intent = %d", code)
	}
	// Cross-runner: an intent id is not a secret — it is quoted to callers —
	// so identity, not possession, has to be what stops another runner using it.
	if _, code := grantForIntent(t, srv, thief, id, nil, []string{"in-flow"}); code != 403 {
		t.Fatalf("another runner spent the intent: %d, want 403", code)
	}
	// ...and that attempt did not burn the owner's one use.
	if _, code := grantForIntent(t, srv, owner, id, nil, []string{"in-flow"}); code != 201 {
		t.Fatalf("owner grant = %d, want 201 (the theft must not have spent it)", code)
	}
	// Replay: the same intent a second time.
	if _, code := grantForIntent(t, srv, owner, id, nil, []string{"in-flow"}); code != 403 {
		t.Fatalf("replayed intent = %d, want 403", code)
	}
	// Re-declaring the same invocation is refused rather than authorized twice.
	if code := call(t, "POST", srv.URL+"/api/v1/executions/intent", owner,
		`{"id":"`+id+`","flow_name":"held"}`, nil); code != 403 {
		t.Fatalf("re-declared invocation = %d, want 403", code)
	}
	// An id-less declaration is a client error, not a silent one.
	if code := call(t, "POST", srv.URL+"/api/v1/executions/intent", owner,
		`{"flow_name":"held"}`, nil); code != 422 {
		t.Fatalf("intent with no id = %d, want 422", code)
	}
	// A grant request with no intent is refused before anything is looked up.
	if code := call(t, "POST", srv.URL+"/api/v1/task-grants", owner,
		`{"secret_names":["in-flow"]}`, nil); code != 422 {
		t.Fatalf("grant with no execution_id = %d, want 422", code)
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
	deployPublishExpose(t, srv, "held", secretFlow("held", "in-flow"))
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
	deployPublishExpose(t, srv, "held", secretFlow("held", "in-flow"))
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
	deployPublishExpose(t, srv, "held", secretFlow("held", "in-flow"))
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

// bareFlow is a minimal document with no external references at all.
func bareFlow(name string) string {
	return `{"name":"` + name + `",
	  "source":{"connector":"gen","action":"gen","config":{"records":1}},
	  "sink":{"connector":"gen","action":"discard"}}`
}

// connectionFlow is a minimal document using one connection.
func connectionFlow(name, conn string) string {
	return `{"name":"` + name + `",
	  "source":{"connector":"sftp","action":"get","connection":"` + conn + `","config":{"path":"/in"}},
	  "sink":{"connector":"gen","action":"discard"}}`
}
