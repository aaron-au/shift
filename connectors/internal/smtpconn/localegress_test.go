package smtpconn

import (
	"context"
	"strings"
	"testing"

	"github.com/aaron-au/shift/sdk"
)

// `allow_local` carries TWO privileges in this connector. One is reachability.
// The other is that mail may be sent to a server which never offers STARTTLS —
// message body, recipients and (with a username set) credentials, all in the
// clear. Mail is the side effect this platform cannot take back, so that half
// is strictly the more dangerous one.
//
// The invariant: a FLOW DOCUMENT alone can never relax it. Both halves are
// exercised against a real in-process SMTP server that advertises no STARTTLS,
// because the branch under test is in dial(), on a live connection — a test of
// validate() alone would say nothing about it.
func TestSendingWithoutSTARTTLSNeedsTheDeploymentNotJustTheDocument(t *testing.T) {
	if testing.Short() {
		t.Skip("binds a TCP port; skipped under -short")
	}
	cases := map[string]struct {
		grant      string // value of SHIFT_ALLOW_LOCAL_EGRESS
		allowLocal bool
		wantErr    bool
	}{
		"no grant, no request":      {"", false, true},
		"no grant, document asks":   {"", true, true},
		"grant, document is silent": {"1", false, true},
		"grant and document agree":  {"1", true, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(sdk.EnvAllowLocalEgress, tc.grant)
			host, port, _ := startSMTPServer(t) // advertises no STARTTLS

			// starttls stays at its default (on): the flow ASKS for encryption
			// and the server cannot provide it. Whether that is refused is the
			// whole question.
			on := true
			s := &sendSink{cfg: config{
				Host: host, Port: port, From: "a@example.com", To: []string{"b@example.com"},
				StartTLS: &on, AllowLocal: tc.allowLocal, TimeoutSeconds: 5,
			}}
			cl, err := s.dial(context.Background())
			if cl != nil {
				t.Cleanup(func() { _ = cl.Close() })
			}
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("refused with both halves present: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("connected: this configuration would put the message, its recipients " +
					"and any credentials on the wire in cleartext")
			}
			if tc.allowLocal && !strings.Contains(err.Error(), sdk.EnvAllowLocalEgress) {
				t.Errorf("a document that asked was refused without naming what an operator "+
					"would have to set: %v", err)
			}
		})
	}
}
