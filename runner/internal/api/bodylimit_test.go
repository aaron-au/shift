package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/runner/internal/auth"
	"github.com/aaron-au/shift/runner/internal/service"
	"github.com/aaron-au/shift/runner/internal/webhook"
)

// limitHandler builds the runner surface WITHOUT a connector binary: these
// tests are about what the HTTP layer accepts, and the accepted-body control
// case only has to reach the task store, not finish.
func limitHandler(t *testing.T) (http.Handler, *service.Service) {
	t.Helper()
	svc := service.New(service.Options{ConnectorDir: t.TempDir()})
	t.Cleanup(func() { _ = svc.Close(30 * time.Second) })
	h := Handler(svc, Options{
		RunnerName: "limit-test", Version: "0.0.0", Started: time.Now(),
		Guard: auth.NewGuard(nil), Hooks: webhook.NewRegistry(),
	})
	return h, svc
}

const limitTestHook = `{"document":{"name":"hook","source":{"connector":"@webhook","action":"ndjson"},` +
	`"sink":{"connector":"gen","action":"discard"}}}`

// TC-043. An oversized webhook body must be REFUSED, not clipped and run.
//
// The bug: `io.ReadAll(io.LimitReader(r.Body, maxWebhookBody))` returns the
// first maxWebhookBody bytes with a nil error, so an over-limit request was
// indistinguishable from an exactly-at-limit one and the truncated prefix was
// submitted as though it were the whole payload — half a record executed, 202
// returned, nothing logged.
//
// The status code alone does not pin the invariant: a handler that answered
// 413 AFTER calling SubmitWith would still pass a code-only assertion while
// executing the truncated payload. So this asserts on the task store, and
// proves that assertion is not vacuous by submitting an in-limit body first
// and requiring the store to show it.
func TestWebhookOversizedBodyIsRefusedAndSubmitsNoTask(t *testing.T) {
	h, svc := limitHandler(t)
	srv := httptest.NewServer(h)
	defer srv.Close()

	if r := do(t, http.MethodPut, srv.URL+"/api/webhooks/ingest", limitTestHook); r.StatusCode != http.StatusOK {
		_ = r.Body.Close()
		t.Fatalf("register = %d, want 200", r.StatusCode)
	}

	// Control: an in-limit body IS submitted, so "no task" below means the
	// request was refused rather than that the store never records anything.
	r := do(t, http.MethodPost, srv.URL+"/hooks/ingest", `{"n":1}`+"\n")
	_ = r.Body.Close()
	if r.StatusCode != http.StatusAccepted {
		t.Fatalf("in-limit trigger = %d, want 202", r.StatusCode)
	}
	if n := len(svc.Tasks(100)); n != 1 {
		t.Fatalf("tasks after an in-limit trigger = %d, want 1 — the store assertion below would be vacuous", n)
	}

	// One byte over the cap. Not a megabyte over: the boundary is where a
	// limit is either enforced or off by one.
	oversized := strings.Repeat("x", maxWebhookBody+1)
	r = do(t, http.MethodPost, srv.URL+"/hooks/ingest", oversized)
	status := r.StatusCode
	_ = r.Body.Close()

	// The store first, deliberately. The invariant is "no task", and a
	// handler that answered 413 after submitting would satisfy a
	// status-code assertion while executing the truncated payload — so the
	// store is what this test is here to check. Still 1 (the control task),
	// never 2.
	if n := len(svc.Tasks(100)); n != 1 {
		t.Errorf("tasks after an oversized trigger = %d, want 1 (the control task only): "+
			"a truncated payload was submitted for execution", n)
	}
	if status != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized trigger = %d, want 413", status)
	}
}

// TC-043, registration half. A webhook DOCUMENT over the cap is a size
// problem and must say so (413) rather than surfacing as a JSON parse error
// that sends the operator hunting a syntax bug in a document that is fine.
func TestWebhookRegistrationOversizedDocumentIs413(t *testing.T) {
	h, _ := limitHandler(t)
	srv := httptest.NewServer(h)
	defer srv.Close()

	// Valid JSON, over the cap: padding rides in an ignored field so the
	// failure can only be the size.
	pad := strings.Repeat("x", maxWebhookDoc)
	body := `{"pad":"` + pad + `","document":{"name":"hook",` +
		`"source":{"connector":"@webhook","action":"ndjson"},` +
		`"sink":{"connector":"gen","action":"discard"}}}`
	r := do(t, http.MethodPut, srv.URL+"/api/webhooks/big", body)
	_ = r.Body.Close()
	if r.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized registration = %d, want 413", r.StatusCode)
	}

	var list struct {
		Webhooks []string `json:"webhooks"`
	}
	getJSON(t, srv.URL+"/api/webhooks", &list)
	if len(list.Webhooks) != 0 {
		t.Fatalf("webhooks = %v, want none — a truncated document was registered", list.Webhooks)
	}
}
