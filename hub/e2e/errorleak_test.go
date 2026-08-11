package e2e

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/hub/internal/api"
	"github.com/aaron-au/shift/hub/internal/pgtest"
	"github.com/aaron-au/shift/hub/internal/store"
)

// The FAILURE path of ADR-0016.
//
// TestTestModeCaptureStaysOnTheRunnerAndNeverReachesTheHub proves the hub sees
// no payload when a run SUCCEEDS. A failure is the harder case and the one
// that was actually broken: an error message is the one string a runner is
// required to send to the hub, the hub stores it durably in `tasks.error` and
// `task_attempts.error`, and every parse error in the engine used to quote the
// value it rejected. A leak there is not transient — it is at rest in the
// control plane after the run, the flow and the data are all gone.
//
// This test does not care WHICH component quoted the payload. It runs real
// failures through a real runner against a real hub and asks the only question
// that matters: is any of it in the hub afterwards. That makes it a gate on
// third-party connectors and on code written after it, not only on the sites
// fixed when it was written.

// The markers exist only in the data plane. Each is distinctive, long enough
// that a truncated echo is still recognisable, and shaped like something whose
// disclosure would matter.
const (
	// Arrives as a malformed NDJSON token, so the engine's own reader is what
	// rejects it.
	parseLeakMarker = "4111111111111111-CARD-DO-NOT-LEAK"
	// Arrives in a 422 body from the origin, so the CONNECTOR is what rejects
	// the response.
	statusLeakMarker = "patient-zero@example-hospital-DO-NOT-LEAK.test"
)

const (
	parseLeakFlow  = "errorleak-parse-e2e"
	statusLeakFlow = "errorleak-status-e2e"
)

func TestAFailedRunLeaksNoPayloadIntoTheHub(t *testing.T) {
	if testing.Short() || coverageRun() {
		t.Skip("needs postgres + real processes")
	}

	dsn := pgtest.DSN(t)
	st, err := store.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	hubLog := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(hubLog, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	h, err := api.Handler(st, api.Options{
		AdminToken: adminToken,
		LeaseTTL:   5 * time.Second,
		LeasePoll:  50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	hub := httptest.NewServer(h)
	t.Cleanup(hub.Close)

	// The data plane. /malformed serves NDJSON whose value is an unquoted
	// marker — a token the parser must reject. /rejected answers 422 with the
	// marker in the body, the shape an API uses to say which record it refused.
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/malformed":
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintf(w, "{\"card\":%s}\n", parseLeakMarker)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = fmt.Fprintf(w, `{"error":"rejected record for %s"}`, statusLeakMarker)
		}
	}))
	t.Cleanup(origin.Close)

	bin := t.TempDir()
	build(t, bin, "runnerd", "github.com/aaron-au/shift/runner/cmd/runnerd")
	build(t, bin, "shift-connector-http", "github.com/aaron-au/shift/connectors/cmd/shift-connector-http")

	runnerLog := &syncBuffer{}
	const listen = "127.0.0.1:18367"
	runnerURL := "http://" + listen
	startRunnerCapture(t, hub.URL, bin, "errorleak-runner", listen, runnerLog)

	waitFor(t, 30*time.Second, func() (bool, string) {
		code, body := runnerGet(t, runnerURL+"/api/status")
		return code == http.StatusOK, "runner not ready: " + body
	})

	// Both runs go straight to the runner (ADR-0016 direct execution), so the
	// only thing that can carry payload to the hub is the failure report.
	runs := []struct {
		flow   string
		path   string
		marker string
	}{
		{parseLeakFlow, "/malformed", parseLeakMarker},
		{statusLeakFlow, "/rejected", statusLeakMarker},
	}
	for _, r := range runs {
		t.Run(r.flow, func(t *testing.T) {
			doc := fmt.Sprintf(`{"name":%q,
			  "source":{"connector":"http","action":"get","config":{"url":%q,"allow_local":true}},
			  "sink":{"connector":"@discard"}}`, r.flow, origin.URL+r.path)
			code, body := runnerReq(t, http.MethodPost, runnerURL+"/api/flows/execute", "", doc)
			if code != http.StatusAccepted {
				t.Fatalf("execute = %d, want 202: %s", code, body)
			}
			var acc struct {
				TaskID string `json:"task_id"`
			}
			if err := json.Unmarshal([]byte(body), &acc); err != nil || acc.TaskID == "" {
				t.Fatalf("execute response = %q (err %v), want a task_id", body, err)
			}

			// The run must FAIL, and the runner's own record of it must carry
			// a non-empty error. Everything below asks what that error
			// contained; a run that succeeded, or failed silently, would make
			// the sweep vacuous.
			var runnerErr string
			waitFor(t, 60*time.Second, func() (bool, string) {
				_, tb := runnerGet(t, runnerURL+"/api/tasks/"+acc.TaskID)
				var tv struct {
					State string `json:"state"`
					Error string `json:"error"`
				}
				_ = json.Unmarshal([]byte(tb), &tv)
				if tv.State == "completed" {
					t.Fatalf("the run SUCCEEDED; this test asserts what a failure reports, "+
						"so it would prove nothing: %s", tb)
				}
				runnerErr = tv.Error
				return tv.State == "failed", "task state " + tv.State
			})
			if runnerErr == "" {
				t.Fatal("the failed task carries no error text; the hub has nothing " +
					"to leak and the assertions below are vacuous")
			}

			// The hub must have been TOLD about the failure — as metadata.
			// Without this the sweep searches a hub that knows nothing.
			var reported store.DirectExecution
			waitFor(t, 60*time.Second, func() (bool, string) {
				var out struct {
					Executions []store.DirectExecution `json:"executions"`
				}
				doJSON(t, hub.URL, "GET", "/api/v1/executions?limit=100", "", &out)
				for _, e := range out.Executions {
					if e.FlowName == r.flow {
						reported = e
						return true, ""
					}
				}
				return false, "no direct execution reported yet"
			})
			if reported.State != "failed" {
				t.Fatalf("hub recorded state %q, want failed", reported.State)
			}
			if reported.Error == "" {
				t.Fatal("the hub stored an empty error for a failed run; the leak " +
					"this test hunts for travels in exactly that field, so an " +
					"empty one makes the sweep meaningless")
			}
		})
	}

	// The doctrine assertion, once, over everything the hub kept.
	for _, marker := range []string{parseLeakMarker, statusLeakMarker} {
		for _, path := range []string{"/api/v1/executions?limit=100", "/api/v1/tasks", "/api/v1/flows"} {
			raw, sc := rawGet(t, hub.URL, path)
			if sc != http.StatusOK {
				t.Fatalf("GET %s = %d", path, sc)
			}
			if strings.Contains(raw, marker) {
				t.Errorf("hub API %s leaked payload from a failure message", path)
			}
		}
		// Truncation is not a defence: an error clipped to its first bytes
		// still puts a customer's card number in the control plane, so the
		// sweep looks for any 12-byte run of the marker as well as the whole.
		for _, needle := range needlesFor(marker) {
			if where := sweepDatabase(t, dsn, needle); len(where) > 0 {
				t.Errorf("payload from a failure message is at rest in the hub database "+
					"(%q in %v)", needle, where)
			}
		}
		if strings.Contains(hubLog.String(), marker) {
			t.Errorf("hub logs leaked payload from a failure message")
		}
		if strings.Contains(runnerLog.String(), marker) {
			t.Errorf("runner logs leaked payload from a failure message")
		}
	}

	// Positive control: the flow NAME is metadata the hub legitimately stores,
	// so the sweep must find it. If it cannot, the sweep is not reading the
	// tables the failures were recorded in and its silence proves nothing.
	if where := sweepDatabase(t, dsn, parseLeakFlow); len(where) == 0 {
		t.Fatal("the database sweep found no trace of the flow name; it is not " +
			"inspecting the tables the failures were recorded in")
	}
	if !strings.Contains(hubLog.String(), "hub.request") {
		t.Fatal("captured no hub log output; the log assertions are vacuous")
	}
}

// needlesFor returns what to hunt for: the marker whole, a 12-byte prefix (the
// shape a clipped error leaves behind), and the encodings a value picks up on
// its way into a column — hex for bytea, base64 for a JSON envelope.
func needlesFor(marker string) []string {
	return []string{
		marker,
		marker[:12],
		hex.EncodeToString([]byte(marker)),
		base64.StdEncoding.EncodeToString([]byte(marker)),
	}
}
