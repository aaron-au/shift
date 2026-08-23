package hubclient

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// newClient wires a Client to a mux-backed test hub.
func newClient(t *testing.T, mux *http.ServeMux) *Client {
	t.Helper()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return New(srv.URL, "rs_secret")
}

func TestNewTrimsTrailingSlash(t *testing.T) {
	c := New("https://hub.example/", "sec")
	if c.base != "https://hub.example" {
		t.Fatalf("base = %q, want no trailing slash", c.base)
	}
}

// Every control-plane call must carry the runner's bearer secret and, when
// there is a body, a JSON content type.
func TestDoSetsAuthAndContentType(t *testing.T) {
	var gotAuth, gotCT, gotBody string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)
	if _, _, err := c.Lease(t.Context(), 7*time.Second); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer rs_secret" {
		t.Errorf("Authorization = %q", gotAuth)
	}
	if gotCT != "application/json" {
		t.Errorf("Content-Type = %q", gotCT)
	}
	if gotBody != `{"wait_seconds":7}` {
		t.Errorf("lease body = %q", gotBody)
	}
}

func TestRegister(t *testing.T) {
	var gotBody map[string]string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/runners/register", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]string{"runner_id": "run-1", "secret": "rs_new"})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	id, c, err := Register(t.Context(), srv.URL, "reg-token", "runner-name")
	if err != nil {
		t.Fatal(err)
	}
	if id != "run-1" {
		t.Fatalf("runner id = %q", id)
	}
	if c.secret != "rs_new" {
		t.Fatalf("secret = %q", c.secret)
	}
	if gotBody["token"] != "reg-token" || gotBody["name"] != "runner-name" {
		t.Fatalf("register body = %+v", gotBody)
	}
}

func TestRegisterNon201(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/runners/register", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"token spent"}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	_, _, err := Register(t.Context(), srv.URL, "spent", "n")
	if err == nil || !strings.Contains(err.Error(), "token spent") {
		t.Fatalf("err = %v, want token-spent 403", err)
	}
}

func TestRegisterMalformedBody(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/runners/register", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{not json`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	if _, _, err := Register(t.Context(), srv.URL, "t", "n"); err == nil {
		t.Fatal("malformed register body accepted")
	}
}

func TestLease(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"task": map[string]any{
				"id":              "task-9",
				"flow_name":       "f",
				"document":        json.RawMessage(`{"name":"f"}`),
				"idempotency_key": "idem-1",
			},
			"lease_ttl_seconds": 30,
		})
	})
	c := newClient(t, mux)

	task, ttl, err := c.Lease(t.Context(), 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if task == nil || task.ID != "task-9" || task.IdempotencyKey != "idem-1" {
		t.Fatalf("task = %+v", task)
	}
	if ttl != 30*time.Second {
		t.Fatalf("ttl = %s", ttl)
	}
	if string(task.Document) != `{"name":"f"}` {
		t.Fatalf("document = %s", task.Document)
	}
}

func TestLeaseNoContent(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)

	task, ttl, err := c.Lease(t.Context(), time.Second)
	if err != nil || task != nil || ttl != 0 {
		t.Fatalf("empty long-poll: task=%v ttl=%v err=%v", task, ttl, err)
	}
}

func TestLeaseErrorStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"slow down"}`))
	})
	c := newClient(t, mux)

	_, _, err := c.Lease(t.Context(), time.Second)
	if err == nil || !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "slow down") {
		t.Fatalf("err = %v, want 429 slow down", err)
	}
}

func TestLeaseMalformedBody(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"task":`)) // truncated
	})
	c := newClient(t, mux)

	if _, _, err := c.Lease(t.Context(), time.Second); err == nil {
		t.Fatal("malformed lease body accepted")
	}
}

func TestHeartbeat(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		wantErr error
		wantOK  bool
	}{
		{"ok", http.StatusNoContent, nil, true},
		{"lease lost", http.StatusConflict, ErrLeaseLost, false},
		{"server error", http.StatusInternalServerError, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /api/v1/tasks/{id}/heartbeat", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			})
			c := newClient(t, mux)
			err := c.Heartbeat(t.Context(), "t1")
			switch {
			case tc.wantOK && err != nil:
				t.Fatalf("want nil, got %v", err)
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			case !tc.wantOK && tc.wantErr == nil && err == nil:
				t.Fatal("want error, got nil")
			}
		})
	}
}

func TestComplete(t *testing.T) {
	var got Result
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/{id}/complete", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)

	res := Result{RecordsIn: 5, RecordsOut: 4, SinkConfirmed: 4, RunnerTaskID: "local-1",
		Ops: []OpStat{{Name: "source", RecordsIn: 5, RecordsOut: 5, Seconds: 0.1}}}
	if err := c.Complete(t.Context(), "t1", res); err != nil {
		t.Fatal(err)
	}
	if got.RecordsIn != 5 || got.RecordsOut != 4 || got.RunnerTaskID != "local-1" || len(got.Ops) != 1 {
		t.Fatalf("hub received %+v", got)
	}
}

func TestCompleteLeaseLost(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/{id}/complete", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
	})
	c := newClient(t, mux)
	if err := c.Complete(t.Context(), "t1", Result{}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("err = %v, want ErrLeaseLost", err)
	}
}

func TestCompleteErrorStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/{id}/complete", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	c := newClient(t, mux)
	if err := c.Complete(t.Context(), "t1", Result{}); err == nil {
		t.Fatal("500 complete accepted")
	}
}

func TestFail(t *testing.T) {
	var got map[string]string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/{id}/fail", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusOK)
	})
	c := newClient(t, mux)
	if err := c.Fail(t.Context(), "t1", "boom"); err != nil {
		t.Fatal(err)
	}
	if got["error"] != "boom" {
		t.Fatalf("fail body = %+v", got)
	}
}

func TestFailLeaseLostAndError(t *testing.T) {
	for _, tc := range []struct {
		status  int
		wantErr error
	}{
		{http.StatusConflict, ErrLeaseLost},
		{http.StatusInternalServerError, nil},
	} {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /api/v1/tasks/{id}/fail", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
		})
		c := newClient(t, mux)
		err := c.Fail(t.Context(), "t1", "x")
		if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
			t.Fatalf("status %d: err = %v, want %v", tc.status, err, tc.wantErr)
		}
		if tc.wantErr == nil && err == nil {
			t.Fatalf("status %d: want error", tc.status)
		}
	}
}

func TestReportExecution(t *testing.T) {
	var got ExecutionReport
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/executions", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusCreated)
	})
	c := newClient(t, mux)
	if err := c.ReportExecution(t.Context(), ExecutionReport{FlowName: "f", Trigger: "webhook", State: "completed", RecordsIn: 3}); err != nil {
		t.Fatal(err)
	}
	if got.FlowName != "f" || got.Trigger != "webhook" || got.RecordsIn != 3 {
		t.Fatalf("report = %+v", got)
	}
}

func TestReportExecutionErrorStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/executions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	})
	c := newClient(t, mux)
	if err := c.ReportExecution(t.Context(), ExecutionReport{}); err == nil {
		t.Fatal("non-201 execution report accepted")
	}
}

func TestResolveConnector(t *testing.T) {
	var gotQuery string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/connectors/{name}/resolve", func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		_ = json.NewEncoder(w).Encode(ConnectorManifest{Name: "http", Version: "1.2.3", Digest: "abc"})
	})
	c := newClient(t, mux)

	m, err := c.ResolveConnector(t.Context(), "http", "1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if m.Name != "http" || m.Version != "1.2.3" || m.Digest != "abc" {
		t.Fatalf("manifest = %+v", m)
	}
	if !strings.Contains(gotQuery, "version=1.2.3") || !strings.Contains(gotQuery, "os=") || !strings.Contains(gotQuery, "arch=") {
		t.Fatalf("query = %q, want version/os/arch", gotQuery)
	}
}

func TestResolveConnectorErrorAndMalformed(t *testing.T) {
	t.Run("status", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/connectors/{name}/resolve", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"no such connector"}`))
		})
		c := newClient(t, mux)
		if _, err := c.ResolveConnector(t.Context(), "nope", ""); err == nil || !strings.Contains(err.Error(), "no such connector") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("malformed", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/connectors/{name}/resolve", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{`))
		})
		c := newClient(t, mux)
		if _, err := c.ResolveConnector(t.Context(), "http", ""); err == nil {
			t.Fatal("malformed manifest accepted")
		}
	})
}

func TestFetchConnector(t *testing.T) {
	artifact := []byte("connector-bytes")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/connectors/{name}/versions/{ver}/artifact", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(artifact)
	})
	c := newClient(t, mux)

	var buf strings.Builder
	if err := c.FetchConnector(t.Context(), ConnectorManifest{Name: "http", Version: "1.0.0"}, &buf); err != nil {
		t.Fatal(err)
	}
	if buf.String() != string(artifact) {
		t.Fatalf("fetched %q", buf.String())
	}
}

func TestFetchConnectorErrorStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/connectors/{name}/versions/{ver}/artifact", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	c := newClient(t, mux)
	if err := c.FetchConnector(t.Context(), ConnectorManifest{Name: "http", Version: "1.0.0"}, io.Discard); err == nil {
		t.Fatal("404 artifact accepted")
	}
}

func TestPublisherKeys(t *testing.T) {
	k1 := []byte("0123456789abcdef0123456789abcdef") // 32 bytes
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/publisher-keys", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{
			{"public_key": base64.StdEncoding.EncodeToString(k1)},
		}})
	})
	c := newClient(t, mux)

	keys, err := c.PublisherKeys(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || string(keys[0]) != string(k1) {
		t.Fatalf("keys = %v", keys)
	}
}

func TestPublisherKeysBadBase64(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/publisher-keys", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{
			{"public_key": "!!!not-base64!!!"},
		}})
	})
	c := newClient(t, mux)
	if _, err := c.PublisherKeys(t.Context()); err == nil || !strings.Contains(err.Error(), "base64") {
		t.Fatalf("err = %v, want base64 error", err)
	}
}

func TestPublisherKeysErrorStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/publisher-keys", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	c := newClient(t, mux)
	if _, err := c.PublisherKeys(t.Context()); err == nil {
		t.Fatal("503 publisher-keys accepted")
	}
}

func TestResolveSecrets(t *testing.T) {
	var gotNames struct {
		Names []string `json:"names"`
	}
	var gotGrant string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/secrets/resolve", func(w http.ResponseWriter, r *http.Request) {
		gotGrant = r.Header.Get("X-Shift-Task-Grant")
		_ = json.NewDecoder(r.Body).Decode(&gotNames)
		_ = json.NewEncoder(w).Encode(map[string]any{"secrets": map[string]string{"api_key": "s3cr3t"}})
	})
	c := newClient(t, mux)

	vals, err := c.ResolveSecrets(t.Context(), TaskGrant{ID: "g1", Token: "t1"}, []string{"api_key"})
	if err != nil {
		t.Fatal(err)
	}
	if vals["api_key"] != "s3cr3t" {
		t.Fatalf("secrets = %+v", vals)
	}
	if len(gotNames.Names) != 1 || gotNames.Names[0] != "api_key" {
		t.Fatalf("names sent = %+v", gotNames.Names)
	}
	// Without the header the hub answers 403 (ADR-0055 §2), so a client that
	// silently dropped it would take every secret-using flow down.
	if gotGrant != "g1.t1" {
		t.Fatalf("grant header = %q, want %q", gotGrant, "g1.t1")
	}
}

// The non-queue capability request (ADR-0055 §3). The runner-direct paths —
// webhook, execute, run, gateway ingress — hold no lease, so this pair of
// calls is the only way they resolve anything at all.
func TestOpenExecutionIntentThenRequestTaskGrant(t *testing.T) {
	var opened struct {
		ID       string `json:"id"`
		FlowName string `json:"flow_name"`
	}
	var got struct {
		ExecutionID string   `json:"execution_id"`
		FlowName    string   `json:"flow_name"`
		SecretNames []string `json:"secret_names"`
		Connections []string `json:"connection_names"`
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/executions/intent", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&opened)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(ExecutionIntent{ID: opened.ID, FlowName: "hooked", FlowVersion: 3})
	})
	mux.HandleFunc("POST /api/v1/task-grants", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(TaskGrant{ID: "g9", Token: "t9"})
	})
	c := newClient(t, mux)

	in, err := c.OpenExecutionIntent(t.Context(), "inv-1", "hooked")
	if err != nil {
		t.Fatal(err)
	}
	if opened.ID != "inv-1" || opened.FlowName != "hooked" {
		t.Fatalf("intent request sent = %+v", opened)
	}
	g, err := c.RequestTaskGrant(t.Context(), in, []string{"prod-sftp"}, []string{"api_key"})
	if err != nil {
		t.Fatal(err)
	}
	if g.ID != "g9" || g.Token != "t9" {
		t.Fatalf("grant = %+v", g)
	}
	// The grant request carries the INTENT, never a flow name: a flow name here
	// would be the runner authorizing itself, which is the hole ADR-0055 §3
	// closed. A client that started sending one again would fail this.
	if got.ExecutionID != "inv-1" || got.FlowName != "" ||
		len(got.SecretNames) != 1 || got.SecretNames[0] != "api_key" ||
		len(got.Connections) != 1 || got.Connections[0] != "prod-sftp" {
		t.Fatalf("request sent = %+v", got)
	}
}

// A refused intent must surface as an error before any capability exists —
// never as a zero intent that then asks for a grant against nothing.
func TestOpenExecutionIntentRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		h    http.HandlerFunc
	}{
		{"not assigned", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":"flow_not_assigned","message":"not assigned"}}`))
		}},
		{"malformed", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":`))
		}},
		{"empty intent", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /api/v1/executions/intent", tc.h)
			c := newClient(t, mux)
			in, err := c.OpenExecutionIntent(t.Context(), "inv-1", "hooked")
			if err == nil {
				t.Fatalf("intent = %+v, want an error", in)
			}
			if !strings.Contains(err.Error(), "hooked") {
				t.Fatalf("err = %v, want it to name the flow", err)
			}
		})
	}
}

func TestRequestTaskGrantRefusals(t *testing.T) {
	// A refusal must surface as an error, never as a zero grant that then
	// resolves nothing and reports a confusing 403 one call later.
	for _, tc := range []struct {
		name string
		h    http.HandlerFunc
	}{
		{"forbidden", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":"reference_not_in_flow","message":"no stored version"}}`))
		}},
		{"malformed", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":`))
		}},
		// A 201 carrying an empty grant is the subtle one: the request
		// "succeeded" and the capability is unusable.
		{"empty grant", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /api/v1/task-grants", tc.h)
			c := newClient(t, mux)
			g, err := c.RequestTaskGrant(t.Context(),
				ExecutionIntent{ID: "inv-1", FlowName: "hooked"}, nil, []string{"api_key"})
			if err == nil {
				t.Fatalf("grant = %+v, want an error", g)
			}
			if !strings.Contains(err.Error(), "hooked") {
				t.Fatalf("err = %v, want it to name the flow", err)
			}
		})
	}
}

func TestResolveSecretsErrorAndMalformed(t *testing.T) {
	t.Run("status", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /api/v1/secrets/resolve", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"bad token"}`))
		})
		c := newClient(t, mux)
		if _, err := c.ResolveSecrets(t.Context(), TaskGrant{ID: "g", Token: "t"}, []string{"a"}); err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("err = %v, want 401", err)
		}
	})
	t.Run("malformed", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /api/v1/secrets/resolve", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"secrets":`))
		})
		c := newClient(t, mux)
		if _, err := c.ResolveSecrets(t.Context(), TaskGrant{ID: "g", Token: "t"}, []string{"a"}); err == nil {
			t.Fatal("malformed secrets accepted")
		}
	})
}

func TestSyncWebhooks(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/webhooks/sync", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"webhooks": []WebhookConfig{
			{Name: "ingest", TokenHash: "h", Document: json.RawMessage(`{"name":"f"}`)},
		}})
	})
	c := newClient(t, mux)

	hooks, err := c.SyncWebhooks(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(hooks) != 1 || hooks[0].Name != "ingest" || hooks[0].TokenHash != "h" {
		t.Fatalf("hooks = %+v", hooks)
	}
}

func TestSyncWebhooksErrorStatus(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/webhooks/sync", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	c := newClient(t, mux)
	if _, err := c.SyncWebhooks(t.Context()); err == nil {
		t.Fatal("500 sync accepted")
	}
}

// The runner asks the hub which gateways to poll (ADR-0038 §4). It sends
// nothing: the hub answers for the identity this credential proves.
func TestSyncGateways(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/gateways/sync", func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > 0 {
			t.Errorf("the runner sent a body; the hub answers for the credential, not for what is asked")
		}
		_, _ = io.WriteString(w, `{"gateways":[
			{"id":"a","url":"https://gw-a.example:8444"},
			{"id":"b","url":""},
			{"id":"","url":"https://gw-d.example:8444"},
			{"id":"c","url":"https://gw-c.example:8444"}]}`)
	})
	c := newClient(t, mux)

	addrs, err := c.SyncGateways(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// A record with no URL is nothing to dial; polling "" would fail forever
	// at the backoff ceiling with nothing useful in the log. A record with no
	// ID is dropped for a sharper reason: the id is what the gateway's
	// certificate is verified against, so polling it unpinned would accept any
	// holder of a control-plane certificate — every runner in the fleet
	// included.
	want := []Gateway{
		{ID: "a", URL: "https://gw-a.example:8444"},
		{ID: "c", URL: "https://gw-c.example:8444"},
	}
	if len(addrs) != len(want) {
		t.Fatalf("addrs = %v, want %v", addrs, want)
	}
	for i := range want {
		if addrs[i] != want[i] {
			t.Fatalf("addrs = %v, want %v", addrs, want)
		}
	}
}

// A failure must be an ERROR, never an empty list: the caller keeps the
// gateways it already polls on error, so "no gateways" and "could not ask"
// must not arrive looking the same.
func TestSyncGatewaysFailsLoudly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"server error", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}},
		{"malformed body", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"gateways":`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/v1/gateways/sync", tc.handler)
			addrs, err := newClient(t, mux).SyncGateways(t.Context())
			if err == nil {
				t.Fatalf("addrs = %v, want an error", addrs)
			}
			if addrs != nil {
				t.Fatalf("addrs = %v on error, want none", addrs)
			}
		})
	}
}

// A cancelled context aborts the transport before any response — the loop
// relies on this to break out of a long-poll on shutdown. The handler has a
// bounded fallback so a missed cancellation can't wedge server shutdown.
func TestContextCancellation(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)

	ctx, cancel := context.WithCancel(t.Context())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	if _, _, err := c.Lease(ctx, 30*time.Second); err == nil {
		t.Fatal("cancelled long-poll returned nil error")
	}
}

// An already-cancelled context is rejected before the request is even sent.
func TestContextAlreadyCancelled(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := c.Lease(ctx, time.Second); err == nil {
		t.Fatal("pre-cancelled context accepted")
	}
}

// readErr falls back to the raw body when there is no {"error":...} field.
func TestReadErrPlainBody(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/lease", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream unavailable"))
	})
	c := newClient(t, mux)
	_, _, err := c.Lease(t.Context(), time.Second)
	if err == nil || !strings.Contains(err.Error(), "502") || !strings.Contains(err.Error(), "upstream unavailable") {
		t.Fatalf("err = %v, want plain 502 body", err)
	}
}

// The cursor must reach the hub in the shape the hub parses (ADR-0037): a
// silent mismatch here would degrade every resume to a full replay with
// nothing reporting that it had.
func TestHeartbeatWithCheckpointSendsTheCursorAndItsIdentity(t *testing.T) {
	var body struct {
		Checkpoint          []byte `json:"checkpoint"`
		CheckpointConnector string `json:"checkpoint_connector"`
		CheckpointVersion   string `json:"checkpoint_version"`
	}
	var gotBody bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/{id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > 0 {
			gotBody = true
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)

	cur := []byte(`{"v":1,"n":42}`)
	if err := c.HeartbeatWithCheckpoint(t.Context(), "t1", cur, "fs", "0.2.0"); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if !gotBody {
		t.Fatal("no body sent; the cursor never reached the hub")
	}
	if string(body.Checkpoint) != string(cur) {
		t.Fatalf("checkpoint = %q, want %q", body.Checkpoint, cur)
	}
	// The identity travels with the cursor because a cursor is only readable
	// by the build that produced it.
	if body.CheckpointConnector != "fs" || body.CheckpointVersion != "0.2.0" {
		t.Fatalf("identity = %q/%q, want fs/0.2.0", body.CheckpointConnector, body.CheckpointVersion)
	}
}

// A heartbeat with no cursor must send no body at all, so a source that
// cannot resume heartbeats exactly as it did before this feature existed —
// and so the hub's COALESCE leaves stored progress alone.
func TestHeartbeatWithoutCursorSendsNoBody(t *testing.T) {
	var length int64
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/tasks/{id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		length = r.ContentLength
		w.WriteHeader(http.StatusNoContent)
	})
	c := newClient(t, mux)
	if err := c.HeartbeatWithCheckpoint(t.Context(), "t1", nil, "fs", "0.2.0"); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if length > 0 {
		t.Fatalf("sent %d bytes for an empty cursor, want none", length)
	}
}
