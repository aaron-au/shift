package oidcauth_test

import (
	"testing"

	"github.com/aaron-au/shift/hub/internal/oidcauth"
	"github.com/aaron-au/shift/hub/internal/oidcauth/oidctest"
)

// The groups claim is an INPUT to authorization (ADR-0054 §2): a group grant
// matches against it. Which means the ways it can be absent, malformed, or
// somewhere else entirely are all reachable states, and each has to resolve to
// "matches no group grant" rather than to a failed login — a subject or email
// grant must keep working regardless of what the IdP does with groups.

func TestGroupsClaimShapes(t *testing.T) {
	idp := oidctest.New(t, clientID)
	v := newVerifier(t, idp)

	cases := map[string]struct {
		claims oidctest.Claims
		want   []string
	}{
		"a list of names": {
			claims: oidctest.Claims{Subject: "u", Groups: []string{"platform", "sre"}},
			want:   []string{"platform", "sre"},
		},
		// Entra emits object ids rather than names. Opaque to us, and that is
		// fine: a grant names whatever the IdP emits.
		"opaque ids": {
			claims: oidctest.Claims{Subject: "u", Groups: []string{"7c9e6679-7425-40de-944b-e07fc1f90ae7"}},
			want:   []string{"7c9e6679-7425-40de-944b-e07fc1f90ae7"},
		},
		"no groups claim at all": {
			claims: oidctest.Claims{Subject: "u"},
			want:   nil,
		},
	}
	for name, c := range cases {
		id, err := v.Verify(t.Context(), idp.Mint(t, c.claims))
		if err != nil {
			t.Fatalf("%s: verify: %v", name, err)
		}
		if len(id.Groups) != len(c.want) {
			t.Errorf("%s: groups = %v, want %v", name, id.Groups, c.want)
			continue
		}
		for i, g := range c.want {
			if id.Groups[i] != g {
				t.Errorf("%s: groups[%d] = %q, want %q", name, i, id.Groups[i], g)
			}
		}
	}
}

// TestASingleStringGroupsClaimIsOneGroup: several IdPs emit a bare string when
// the caller is in exactly one group. Reading that as zero groups would drop a
// legitimate grant on the one-group case and nowhere else — the worst shape a
// bug can take, because it looks like a permissions problem with that person.
func TestASingleStringGroupsClaimIsOneGroup(t *testing.T) {
	idp := oidctest.New(t, clientID)
	v := newVerifier(t, idp)

	raw := idp.MintRawClaims(t, map[string]any{
		"iss": idp.Issuer(), "sub": "u", "aud": clientID, "groups": "platform",
	})
	id, err := v.Verify(t.Context(), raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(id.Groups) != 1 || id.Groups[0] != "platform" {
		t.Fatalf("groups = %v, want [platform]", id.Groups)
	}
}

// TestAnUnreadableGroupsClaimIsNotAFailedLogin: a claim of the wrong JSON type
// yields NO groups, and the login still succeeds. The alternative — rejecting
// the token — would let an IdP misconfiguration lock out everyone holding a
// subject or email grant, which is the population that includes the
// administrator who has to fix it.
func TestAnUnreadableGroupsClaimIsNotAFailedLogin(t *testing.T) {
	idp := oidctest.New(t, clientID)
	v := newVerifier(t, idp)

	for name, groups := range map[string]any{
		"a number":             42,
		"an object":            map[string]any{"platform": true},
		"a list of numbers":    []any{1, 2},
		"a list with an empty": []any{"platform", ""},
	} {
		raw := idp.MintRawClaims(t, map[string]any{
			"iss": idp.Issuer(), "sub": "u", "aud": clientID, "groups": groups,
		})
		id, err := v.Verify(t.Context(), raw)
		if err != nil {
			t.Errorf("%s: verify failed: %v — an unreadable groups claim must not reject the login", name, err)
			continue
		}
		for _, g := range id.Groups {
			if g == "" {
				t.Errorf("%s: an empty group name survived; it would match a grant nobody meant to write", name)
			}
		}
	}
}

// TestGroupsClaimNameIsConfigurable: there is no standard claim name, so a
// deployment sets one. A hub reading the default while the IdP emits something
// else silently grants nobody — the failure has no error message anywhere.
func TestGroupsClaimNameIsConfigurable(t *testing.T) {
	idp := oidctest.New(t, clientID)
	v, err := oidcauth.New(t.Context(), oidcauth.Config{
		IssuerURL: idp.Issuer(), ClientID: clientID,
		GroupsClaim: "https://shift.example/claims/groups",
	})
	if err != nil {
		t.Fatal(err)
	}

	raw := idp.Mint(t, oidctest.Claims{
		Subject: "u", Groups: []string{"platform"},
		GroupsClaim: "https://shift.example/claims/groups",
	})
	id, err := v.Verify(t.Context(), raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(id.Groups) != 1 || id.Groups[0] != "platform" {
		t.Fatalf("groups from the configured claim = %v, want [platform]", id.Groups)
	}

	// The same token read by a verifier expecting the DEFAULT claim name finds
	// nothing — which is what makes the configuration load bearing.
	def := newVerifier(t, idp)
	plain, err := def.Verify(t.Context(), raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(plain.Groups) != 0 {
		t.Fatalf("default-claim verifier read %v from a namespaced claim", plain.Groups)
	}
}

// TestIssuerIsReported: the grant API defaults a new grant's issuer to this,
// and a grant written against the wrong issuer silently never matches.
func TestIssuerIsReported(t *testing.T) {
	idp := oidctest.New(t, clientID)
	if got := newVerifier(t, idp).Issuer(); got != idp.Issuer() {
		t.Fatalf("Issuer() = %q, want %q", got, idp.Issuer())
	}
}
