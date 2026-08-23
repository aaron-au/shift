package ftpconn

import (
	"strings"
	"testing"

	"github.com/aaron-au/shift/sdk"
)

// `allow_local` carries TWO privileges in this connector. One is reachability.
// The other is that credentials may travel over an unencrypted FTP control
// connection — a password in the clear, on the wire, to every hop, and the same
// password on every subsequent run. That is strictly the more dangerous half,
// and tlsConfig's comment already argues the general point: verification and
// reachability are separate privileges.
//
// The invariant here is narrow and absolute: a FLOW DOCUMENT alone can never
// cause this connector to send a password in the clear. Only a deployment can
// permit it, and only then does the document's request take effect.
func TestPlaintextCredentialsNeedTheDeploymentNotJustTheDocument(t *testing.T) {
	off := false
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

			c := &config{Host: "h", User: "u", Password: "hunter2", ExplicitTLS: &off, AllowLocal: tc.allowLocal}
			err := c.validateConn()
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("refused with both halves present: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("accepted: this configuration puts the password on the wire in cleartext")
			}
			// Whatever refused it, the message must not quote the password.
			if strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("the error quotes the credential it rejected: %v", err)
			}
			if tc.allowLocal && !strings.Contains(err.Error(), sdk.EnvAllowLocalEgress) {
				t.Errorf("a document that asked was refused without naming what an operator "+
					"would have to set: %v", err)
			}
		})
	}
}

// Anonymous login over plaintext discloses nothing and stays permitted with no
// deployment grant at all — otherwise the rule above would be read as "FTPS or
// nothing", which is not what it says.
func TestAnonymousPlaintextFTPStillNeedsNoCapability(t *testing.T) {
	t.Setenv(sdk.EnvAllowLocalEgress, "")

	off := false
	c := &config{Host: "ftp.example.com", ExplicitTLS: &off}
	if err := c.validateConn(); err != nil {
		t.Fatalf("anonymous plaintext FTP to a public host was refused: %v", err)
	}
}
