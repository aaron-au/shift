package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/hub/internal/pgtest"
	"github.com/aaron-au/shift/hub/internal/store"
	"github.com/jackc/pgx/v5"
)

// SHIFT_HUB_BOOTSTRAP_ADMIN seeds the FIRST admin grant and must then go inert
// forever (ADR-0054 §3). Inert is the load-bearing half: the variable is meant
// to be safe to leave in a manifest, which is only true if it cannot re-grant
// access to an identity an administrator has since revoked.

func TestBootstrapAdminSeedsOnceAndThenDoesNothing(t *testing.T) {
	s := open(t)
	ctx := t.Context()

	seeded, err := s.SeedBootstrapAdmin(ctx, "https://idp.example", "founder@example.com")
	if err != nil || !seeded {
		t.Fatalf("first seed = %v, %v; want true", seeded, err)
	}
	gs, err := s.Grants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(gs) != 1 || gs[0].Role != "admin" || gs[0].Value != "founder@example.com" {
		t.Fatalf("seeded grants = %+v", gs)
	}

	// Revoke, as an administrator would, then boot again with the variable
	// still set. It must NOT come back.
	if err := s.DeleteGrant(ctx, gs[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutGrant(ctx, "https://idp.example", store.GrantSubject, "someone-else", "viewer", "test"); err != nil {
		t.Fatal(err)
	}
	seeded, err = s.SeedBootstrapAdmin(ctx, "https://idp.example", "founder@example.com")
	if err != nil {
		t.Fatal(err)
	}
	if seeded {
		t.Fatal("bootstrap re-seeded a revoked admin — the variable is not inert, so leaving it in a manifest is a standing back door")
	}
}

// TestBootstrapAdminSerializesOnItsAdvisoryLock is the regression test for a
// race an external review found (2026-08-23).
//
// The seed used to COUNT and then INSERT as two statements. HA replicas all
// start at once — that is what HA means — so two of them, configured with
// different specs, could each observe an empty table and each seed an admin.
// The UNIQUE constraint does not catch it: it keys on the match value, and two
// different identities collide on nothing.
//
// This asserts the MECHANISM rather than trying to win a scheduling race,
// because a race test here does not work: the first attempt at this test fired
// eight goroutines at one pool, they serialized on connections, each saw the
// previous winner's committed row, and the test passed with the lock removed.
// A concurrency test that passes against the broken code is worse than no test
// — it reports safety it never checked.
//
// So: hold 823402 on a separate connection, and require that a seed cannot
// proceed. That is deterministic, and it fails if the lock is removed or its
// id changed.
func TestBootstrapAdminSerializesOnItsAdvisoryLock(t *testing.T) {
	dsn := pgtest.DSN(t)
	s, err := store.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	// A rival "replica": its own connection, holding the seed lock.
	rival, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rival.Close(context.Background()) }()
	if _, err := rival.Exec(t.Context(), `SELECT pg_advisory_lock(823402)`); err != nil {
		t.Fatal(err)
	}

	// With the lock held elsewhere, a seed must BLOCK. Not fail, not fall
	// through and insert — block, so that when it does proceed it observes the
	// winner's committed state.
	blocked, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := s.SeedBootstrapAdmin(blocked, "https://idp.example", "rival@example.com")
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a seed completed while another replica held 823402 — it is not serialized, " +
				"so two differently-configured replicas can each seed an admin")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("seed failed for the wrong reason: %v (want a blocked context)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the seed neither blocked nor returned")
	}

	// Release, and the same call now succeeds — proving the block above was
	// the lock and not something broken.
	if _, err := rival.Exec(t.Context(), `SELECT pg_advisory_unlock(823402)`); err != nil {
		t.Fatal(err)
	}
	seeded, err := s.SeedBootstrapAdmin(t.Context(), "https://idp.example", "founder@example.com")
	if err != nil || !seeded {
		t.Fatalf("seed after release = %v, %v; want true", seeded, err)
	}
	gs, err := s.Grants(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(gs) != 1 {
		t.Fatalf("bootstrap left %d grants: %+v — every extra one is an administrator nobody chose", len(gs), gs)
	}
}

func TestBootstrapAdminAcceptsAnIssuerSubjectSpec(t *testing.T) {
	s := open(t)
	ctx := t.Context()

	// For an IdP that emits no usable email.
	if _, err := s.SeedBootstrapAdmin(ctx, "https://ignored.example", "https://idp.example|sub-42"); err != nil {
		t.Fatal(err)
	}
	g, err := s.ResolveGrant(ctx, "https://idp.example", "sub-42", "", nil)
	if err != nil {
		t.Fatalf("the seeded subject grant does not resolve: %v", err)
	}
	if g.Role != "admin" || g.Kind != store.GrantSubject {
		t.Fatalf("seeded grant = %+v, want an admin subject grant", g)
	}
}

func TestBootstrapAdminRejectsAnIncompleteSpec(t *testing.T) {
	s := open(t)

	// An empty spec is "not configured", not an error.
	if seeded, err := s.SeedBootstrapAdmin(t.Context(), "https://idp.example", ""); seeded || err != nil {
		t.Fatalf("empty spec = %v, %v; want false, nil", seeded, err)
	}
	// A spec with a separator but nothing either side cannot name anyone, and
	// silently seeding nothing would leave a deployment with no way in.
	for _, spec := range []string{"|sub", "https://idp.example|", "|"} {
		if _, err := s.SeedBootstrapAdmin(t.Context(), "", spec); err == nil {
			t.Errorf("spec %q was accepted", spec)
		} else if !strings.Contains(err.Error(), "issuer") {
			t.Errorf("spec %q error = %v, want it to name what is missing", spec, err)
		}
	}
}
