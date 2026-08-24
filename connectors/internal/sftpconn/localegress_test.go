package sftpconn

import (
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/aaron-au/shift/sdk"
	"golang.org/x/crypto/ssh"
)

// testHostKeyLine is a real authorized_keys line for a freshly generated key —
// the thing an operator pastes into `host_key`.
func testHostKeyLine(t *testing.T) string {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pk, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return string(ssh.MarshalAuthorizedKey(pk))
}

// `allow_local` carries TWO privileges in this connector, and the second is the
// dangerous one: with no `host_key`, it also turns off SSH host-key
// verification. That is not "which hosts are reachable" — it means the first
// machine to answer on that address receives the flow's SFTP credentials and
// serves back whatever files it likes, with nothing afterwards to show it
// happened.
//
// So the document alone must never be able to buy it. hostKeyCallback is tested
// directly, below the config validation that also refuses, because a
// belt-and-braces check is only worth having if something proves the braces are
// there.
func TestAnUnverifiedHostKeyNeedsTheDeploymentNotJustTheDocument(t *testing.T) {
	cases := map[string]struct {
		grant      string // value of SHIFT_ALLOW_LOCAL_EGRESS
		allowLocal bool
		wantSkip   bool // host-key verification skipped
	}{
		"no grant, no request":      {"", false, false},
		"no grant, document asks":   {"", true, false},
		"grant, document is silent": {"1", false, false},
		"grant and document agree":  {"1", true, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(sdk.EnvAllowLocalEgress, tc.grant)

			c := &config{Host: "h", User: "u", Password: "p", AllowLocal: tc.allowLocal}
			cb, err := c.hostKeyCallback()
			if tc.wantSkip {
				if err != nil || cb == nil {
					t.Fatalf("verification not relaxed with both halves present: cb=%v err=%v", cb, err)
				}
				return
			}
			if err == nil {
				t.Fatal("host-key verification was skipped; the flow's credentials now go to " +
					"whatever answers on that address")
			}
			if !strings.Contains(err.Error(), "host_key") {
				t.Errorf("error does not tell the author to pin a host key: %v", err)
			}
			if tc.allowLocal && !strings.Contains(err.Error(), sdk.EnvAllowLocalEgress) {
				t.Errorf("a document that asked was refused without naming what an operator "+
					"would have to set: %v", err)
			}
		})
	}
}

// A pinned host_key is verification, and it never depended on the capability —
// it must keep working on a deployment that grants nothing.
func TestAPinnedHostKeyIsHonouredWithoutAnyDeploymentGrant(t *testing.T) {
	t.Setenv(sdk.EnvAllowLocalEgress, "")

	c := &config{Host: "h", User: "u", Password: "p", HostKey: testHostKeyLine(t)}
	cb, err := c.hostKeyCallback()
	if err != nil || cb == nil {
		t.Fatalf("a pinned host key was not honoured: cb=%v err=%v", cb, err)
	}
}
