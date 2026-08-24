// Package payloadtest asserts that an error does not carry payload.
//
// The contract (ADR-0016): the hub is the control plane and never holds
// payload data. An engine error breaks that quietly, because the path is not
// obvious from any one file — a format reader or a coerce operator quotes the
// value it rejected, the pipeline wraps it as a *stream.OpError, the runner
// puts it in the execution report, and the hub writes it to `tasks.error`,
// where it outlives the run that produced it. Every step in that chain is
// correct on its own. The leak is the composition.
//
// Nothing else in the suite would notice. A test asserting `err != nil`
// passes either way, and so does a test asserting the message names the
// field. The value being in there too is invisible unless something looks.
//
//	err := readAll(t, csvf.NewReader(input, opts))
//	payloadtest.AssertFree(t, err, "4111111111111111")
//
// The rule the engine follows is in engine/record/parseerr.go: name the
// field, the row, the column and the wanted KIND, never the value. The value
// is available to an author through test-mode capture (ADR-0014), which is
// runner-only, bounded, redacted and ephemeral.
//
// # Truncation is not a defence
//
// AssertFree fails on any 8-byte run of the marker, not only on the whole of
// it. The natural "fix" for a leaky error is to clip it — the engine had a
// clip() helper doing exactly that — and a clipped credit card number is
// still a credit card number in the hub's database. A harness that accepted
// prefixes would have blessed the very shape it exists to catch.
package payloadtest

import (
	"strings"
	"testing"
)

// window is the shortest run of a marker treated as a leak. Eight bytes is
// short enough to catch a truncated echo and long enough that ordinary error
// prose ("expected") never collides with a marker chosen for a test.
const window = 8

// AssertFree fails t if err is nil, or if err's message contains any of the
// payload strings (or an 8-byte or longer run of one).
//
// A nil err is a failure rather than a pass: the call under test accepted the
// input, so the assertion never ran. That is the vacuity this harness exists
// to avoid — an error-message check whose error never happened is decoration.
func AssertFree(tb testing.TB, err error, payload ...string) {
	tb.Helper()
	if err == nil {
		tb.Fatal("payloadtest: no error, so nothing was asserted — the call " +
			"under test accepted the input it was supposed to reject")
	}
	if len(payload) == 0 {
		tb.Fatal("payloadtest: no payload markers given")
	}
	msg := err.Error()
	for _, p := range payload {
		if len(p) < window {
			tb.Fatalf("payloadtest: marker %q is shorter than %d bytes; a short "+
				"marker collides with ordinary error prose and proves nothing", p, window)
		}
		if run, ok := leaked(msg, p); ok {
			tb.Errorf("payload reached an error message: %q appears in\n\t%s\n"+
				"An engine error is reported to the hub and stored durably; "+
				"it must name the field and the wanted kind, never the value "+
				"(ADR-0016, engine/record/parseerr.go).", run, msg)
		}
	}
}

// leaked reports the longest run of p found in msg, if any run reaches the
// window length.
func leaked(msg, p string) (string, bool) {
	for size := len(p); size >= window; size-- {
		for i := 0; i+size <= len(p); i++ {
			if strings.Contains(msg, p[i:i+size]) {
				return p[i : i+size], true
			}
		}
	}
	return "", false
}
