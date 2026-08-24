package main

import (
	"errors"
	"strings"
	"testing"
)

// TC-042. The runner's control API executes supplied flows, registers
// webhooks, starts benchmarks and serves ADR-0014 capture samples. Bound to a
// reachable address with no authenticator it is remote code execution — so
// startup must REFUSE, not warn and serve.
//
// The refusal is only as good as the address classification behind it. The
// original test was `strings.HasPrefix(listen, "127.0.0.1:")`, which called
// every wildcard bind non-loopback-shaped by accident and 127.5.5.5 exposed;
// each row below is a spelling that test got wrong or would get wrong.
func TestControlAuthErr(t *testing.T) {
	cases := []struct {
		name     string
		listen   string
		loopback bool
	}{
		// Loopback: nothing off this host can reach it.
		{"ipv4 loopback", "127.0.0.1:8340", true},
		{"ipv4 loopback elsewhere in 127/8", "127.5.5.5:8340", true},
		{"ipv6 loopback", "[::1]:8340", true},
		{"localhost name", "localhost:8340", true},
		{"localhost name, mixed case", "LocalHost:8340", true},

		// Wildcard: every interface the host has, which is the exposure the
		// prefix test was written to catch and did not.
		{"wildcard ipv4", "0.0.0.0:8340", false},
		{"wildcard ipv6", "[::]:8340", false},
		{"bare port", ":8340", false},
		{"empty address (http.Server reads it as :http)", "", false},

		// Names and routable addresses.
		{"hostname", "runner.internal:8340", false},
		{"non-loopback ipv4", "10.1.2.3:8340", false},
		{"non-loopback ipv6", "[2001:db8::1]:8340", false},

		// runnerd serves TCP only; a socket path is not an address it can
		// bind, and the classifier must not guess it is safe.
		{"unix socket path", "/var/run/shift/runner.sock", false},
		{"host with no port", "127.0.0.1", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := loopbackListen(tc.listen); got != tc.loopback {
				t.Errorf("loopbackListen(%q) = %v, want %v", tc.listen, got, tc.loopback)
			}

			// Without users: only a loopback bind may start.
			err := controlAuthErr(tc.listen, false)
			switch {
			case tc.loopback && err != nil:
				t.Errorf("controlAuthErr(%q, no users) = %v, want nil — a loopback bind is reachable "+
					"from nowhere else and must keep working with no credentials configured", tc.listen, err)
			case !tc.loopback && err == nil:
				t.Errorf("controlAuthErr(%q, no users) = nil, want a refusal — this address is "+
					"reachable from another host with no authenticator in front of it", tc.listen)
			}
			if err != nil {
				if !errors.Is(err, errControlUnauthenticated) {
					t.Errorf("controlAuthErr(%q) = %v, does not wrap errControlUnauthenticated", tc.listen, err)
				}
				// The operator has to be able to act on it without reading the
				// source: both remedies, named.
				for _, want := range []string{"SHIFT_RUNNER_USERS", "127.0.0.1:8340", tc.listen} {
					if !strings.Contains(err.Error(), want) {
						t.Errorf("refusal for %q does not mention %q: %v", tc.listen, want, err)
					}
				}
			}

			// With users: every address starts, because the surface is
			// authenticated. A gate that refused here would make the fix
			// impossible to apply.
			if err := controlAuthErr(tc.listen, true); err != nil {
				t.Errorf("controlAuthErr(%q, users configured) = %v, want nil", tc.listen, err)
			}
		})
	}
}
