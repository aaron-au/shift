package httpconn

// A remote system's response body is payload (ADR-0016). The connector may
// report the STATUS, which is metadata, and must not report the body, which
// routinely contains the very records that were rejected — "invalid email:
// bob@example.com" is the normal shape of a 422 from an API.
//
// The path that makes this matter: connector error → runner execution report
// → hub `tasks.error`, stored durably and outliving the run. The same rule is
// applied to the engine's parse errors in engine/record/parseerr.go.

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aaron-au/shift/engine/payloadtest"
)

// leakMarker is shaped like the thing that makes a leak expensive.
const leakMarker = "patient.zero@example-hospital.test"

func errorBodyServer(t *testing.T, status int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"error":"rejected record for %s"}`, leakMarker)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestGetSourceErrorDoesNotCarryTheResponseBody(t *testing.T) {
	allowLocalEgress(t)
	srv := errorBodyServer(t, http.StatusUnprocessableEntity)
	s := &getSource{}
	ctx := context.Background()
	if err := s.Open(ctx, fmt.Appendf(nil, `{"url":%q,"allow_local":true}`, srv.URL)); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = s.Close() }()

	_, err := s.Next(ctx)
	payloadtest.AssertFree(t, err, leakMarker)
	// Stripping the body must not strip the diagnosis: the status is what
	// tells the author whether to fix the flow or call the partner.
	if got := err.Error(); !strings.Contains(got, "422") {
		t.Errorf("error no longer reports the status: %q", got)
	}
}

func TestPostSinkErrorDoesNotCarryTheResponseBody(t *testing.T) {
	allowLocalEgress(t)
	srv := errorBodyServer(t, http.StatusBadRequest)
	s := &postSink{}
	ctx := context.Background()
	if err := s.Open(ctx, fmt.Appendf(nil, `{"url":%q,"allow_local":true}`, srv.URL)); err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = s.Close() }()

	err := s.Write(ctx, oneRecordBatch(t))
	payloadtest.AssertFree(t, err, leakMarker)
	if got := err.Error(); !strings.Contains(got, "400") {
		t.Errorf("error no longer reports the status: %q", got)
	}
}
