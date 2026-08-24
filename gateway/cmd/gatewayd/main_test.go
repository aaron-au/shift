package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// loopbackOnly decides whether gatewayd may start WITHOUT a control-listener
// credential. Getting it wrong in the permissive direction ships an
// unauthenticated /poll on a public interface, so the bare-port and
// all-interfaces forms matter more than the obvious loopback ones — those are
// exactly what a container image ships with.
func TestLoopbackOnly(t *testing.T) {
	cases := map[string]bool{
		"127.0.0.1:8444": true,
		"localhost:8444": true,
		"[::1]:8444":     true,

		":8444":          false, // all interfaces — the container default
		"0.0.0.0:8444":   false,
		"[::]:8444":      false,
		"10.0.0.5:8444":  false,
		"gateway-0:8444": false, // a name we cannot resolve to loopback here
		"garbage":        false, // unparseable: assume the worst
		"":               false,
	}
	for addr, want := range cases {
		if got := loopbackOnly(addr); got != want {
			t.Errorf("loopbackOnly(%q) = %v, want %v", addr, got, want)
		}
	}
}

// The control-listener shared secret is a LOOPBACK AFFORDANCE, and this is the
// test that makes that sentence true rather than aspirational.
//
// The failure this guards against is not a wrong answer, it is a quiet one: a
// deployment that sets the token on a public control bind, sees the gateway
// start, and believes the port is authenticated. Off-loopback the token must
// stop the process, never be dropped on the floor.
func TestControlSecretIsALoopbackAffordance(t *testing.T) {
	const secret = "s3cr3t-control-token"

	t.Run("loopback keeps it", func(t *testing.T) {
		t.Setenv("SHIFT_GATEWAY_CONTROL_TOKEN", secret)
		got, err := controlSecret("127.0.0.1:8444")
		if err != nil {
			t.Fatalf("loopback bind refused a control token: %v", err)
		}
		if got != secret {
			t.Errorf("controlSecret = %q, want the configured token", got)
		}
	})

	t.Run("off-loopback refuses to start", func(t *testing.T) {
		for _, addr := range []string{":8444", "0.0.0.0:8444", "10.0.0.5:8444"} {
			t.Setenv("SHIFT_GATEWAY_CONTROL_TOKEN", secret)
			got, err := controlSecret(addr)
			if err == nil {
				t.Fatalf("controlSecret(%q) accepted a shared secret off-loopback", addr)
			}
			if got != "" {
				t.Errorf("controlSecret(%q) returned a token alongside its error", addr)
			}
			// A refusal that quotes the credential writes it to stderr and to
			// whatever collects the exit reason.
			if strings.Contains(err.Error(), secret) {
				t.Errorf("the refusal quotes the token: %v", err)
			}
		}
	})

	// The file form is how compose and k8s hand a secret over, so a gate that
	// only read the env variable would be bypassable by using the other one.
	t.Run("the file form takes the same gate", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(p, []byte(secret+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SHIFT_GATEWAY_CONTROL_TOKEN", "")
		t.Setenv("SHIFT_GATEWAY_CONTROL_TOKEN_FILE", p)

		if got, err := controlSecret("localhost:8444"); err != nil || got != secret {
			t.Errorf("loopback: got %q, err %v — want the file's token", got, err)
		}
		if _, err := controlSecret(":8444"); err == nil {
			t.Error("a token from a FILE walked past the loopback gate")
		}
	})

	t.Run("unset is not a token", func(t *testing.T) {
		t.Setenv("SHIFT_GATEWAY_CONTROL_TOKEN", "")
		t.Setenv("SHIFT_GATEWAY_CONTROL_TOKEN_FILE", "")
		for _, addr := range []string{"127.0.0.1:8444", ":8444"} {
			got, err := controlSecret(addr)
			if err != nil || got != "" {
				t.Errorf("controlSecret(%q) = %q, %v — want no token and no error", addr, got, err)
			}
		}
	})
}
