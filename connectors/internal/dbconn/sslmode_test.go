package dbconn

// libpq's `prefer` asks for TLS and continues in CLEARTEXT when the server
// declines — no error, no warning, and the password we assembled into the DSN
// on the wire. A default whose failure mode is invisible is a trap, so the
// default here is `require`.

import (
	"strings"
	"testing"
)

func dsnFor(t *testing.T, c *config) string {
	t.Helper()
	if err := c.validateConn(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	dsn, err := c.dsn()
	if err != nil {
		t.Fatalf("dsn: %v", err)
	}
	return dsn
}

func TestTheDefaultSSLModeIsRequireNotPrefer(t *testing.T) {
	c := &config{Host: "db.internal", Database: "orders", User: "svc", Password: "hunter2"}
	dsn := dsnFor(t, c)

	if !strings.Contains(dsn, "sslmode=require") {
		t.Fatalf("dsn = %q, want sslmode=require", redactDSN(dsn))
	}
	if strings.Contains(dsn, "sslmode=prefer") {
		t.Fatalf("dsn = %q: prefer downgrades to cleartext silently", redactDSN(dsn))
	}
}

// The point is the DEFAULT, not a ban: a database with no TLS is still
// reachable, it just has to be said out loud in the flow document.
func TestAnExplicitSSLModeIsHonoured(t *testing.T) {
	for _, mode := range []string{"disable", "verify-full", "prefer"} {
		c := &config{Host: "db.internal", Database: "orders", SSLMode: mode}
		if dsn := dsnFor(t, c); !strings.Contains(dsn, "sslmode="+mode) {
			t.Errorf("sslmode %q was not honoured: %q", mode, redactDSN(dsn))
		}
	}
}

// A caller-supplied DSN is their whole connection string, including whatever
// sslmode it carries or omits. Rewriting it would be editing a credential we
// were handed.
func TestAFullDSNIsPassedThroughUntouched(t *testing.T) {
	//nolint:gosec // G101: a fabricated DSN, and the password is the point — the
	// test asserts the string is handed back byte for byte.
	const given = "postgres://svc:hunter2@db.internal:5432/orders?sslmode=disable"
	c := &config{DSN: given}
	if dsn := dsnFor(t, c); dsn != given {
		t.Errorf("dsn = %q, want it untouched", redactDSN(dsn))
	}
}

// redactDSN keeps a failure message from printing the password in the fixture,
// which is the same rule the connector itself follows (ADR-0010, TC-036).
func redactDSN(dsn string) string {
	if i := strings.Index(dsn, "://"); i >= 0 {
		if j := strings.Index(dsn[i:], "@"); j >= 0 {
			return dsn[:i+3] + "***" + dsn[i+j:]
		}
	}
	return dsn
}
