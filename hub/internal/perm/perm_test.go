package perm_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/aaron-au/shift/hub/internal/perm"
)

// TestViewerIsExactlyTheReads pins the convention the viewer role is DEFINED
// by (ADR-0054 §1). Adding a read permission and forgetting to put it in the
// viewer set would otherwise silently create a permission no read-only role
// can ever hold — and the failure mode is a viewer who cannot see something,
// which nobody reports as a security bug.
func TestViewerIsExactlyTheReads(t *testing.T) {
	var want []perm.P
	for _, p := range perm.All {
		if strings.HasSuffix(string(p), ":read") {
			want = append(want, p)
		}
	}
	got := perm.Of(perm.RoleViewer)
	if len(got) != len(want) {
		t.Fatalf("viewer holds %v, but the :read permissions are %v", got, want)
	}
	for _, p := range want {
		if !perm.Has(perm.RoleViewer, p) {
			t.Errorf("viewer is missing %s", p)
		}
	}
}

// TestAdminHoldsEverything: the admin role must not drift behind the
// vocabulary. A permission added to All and to no role is unreachable.
func TestAdminHoldsEverything(t *testing.T) {
	for _, p := range perm.All {
		if !perm.Has(perm.RoleAdmin, p) {
			t.Errorf("admin is missing %s", p)
		}
	}
}

// TestEveryPermissionIsReachable: every permission must be held by at least
// one non-admin role, or it is admin-only by accident rather than by decision.
// The four here are admin-only BY DECISION, and naming them means adding a
// fifth is a deliberate edit to this list.
func TestEveryPermissionIsReachable(t *testing.T) {
	adminOnly := []perm.P{perm.UsersAdmin, perm.SecretsWrite}
	for _, p := range perm.All {
		if slices.Contains(adminOnly, p) {
			continue
		}
		held := false
		for _, r := range perm.Roles {
			if r != perm.RoleAdmin && perm.Has(r, p) {
				held = true
				break
			}
		}
		if !held {
			t.Errorf("%s is held by no role but admin — intended? add it to adminOnly if so", p)
		}
	}
}

// TestUnknownRoleCarriesNothing: a typo in a grant, or a role written by a
// NEWER hub, must deny — never fall through to something permissive.
func TestUnknownRoleCarriesNothing(t *testing.T) {
	for _, role := range []string{"", "superuser", "Admin", "root"} {
		if got := perm.Of(role); len(got) != 0 {
			t.Errorf("role %q carries %v, want nothing", role, got)
		}
		if perm.Valid(role) {
			t.Errorf("role %q reported valid", role)
		}
		if perm.Rank(role) >= 0 {
			t.Errorf("role %q ranks %d, want below every known role", role, perm.Rank(role))
		}
	}
}

// TestRoleSeparation pins the two splits that carry the most weight: a
// developer may author but not promote, and nobody but admin writes secrets.
func TestRoleSeparation(t *testing.T) {
	if !perm.Has(perm.RoleDeveloper, perm.FlowsWrite) {
		t.Error("developer cannot write flows")
	}
	if perm.Has(perm.RoleDeveloper, perm.FlowsPublish) {
		t.Error("developer can publish — authoring and promoting must be separate")
	}
	if !perm.Has(perm.RolePublisher, perm.FlowsPublish) {
		t.Error("publisher cannot publish")
	}
	for _, r := range []string{perm.RoleViewer, perm.RoleOperator, perm.RoleDeveloper, perm.RolePublisher} {
		if perm.Has(r, perm.SecretsWrite) {
			t.Errorf("%s can write secrets", r)
		}
		if perm.Has(r, perm.UsersAdmin) {
			t.Errorf("%s can administer users", r)
		}
	}
}

// TestMostPrivilegedWins: overlapping GROUP grants resolve upward, so adding
// someone to a second group can never take access away (ADR-0054 §2).
func TestMostPrivilegedWins(t *testing.T) {
	cases := []struct {
		in   []string
		want string
	}{
		{[]string{"viewer", "developer"}, "developer"},
		{[]string{"admin", "viewer"}, "admin"},
		{[]string{"operator", "developer"}, "developer"},
		{[]string{"nonsense", "viewer"}, "viewer"},
		{[]string{"nonsense"}, ""},
		{nil, ""},
	}
	for _, c := range cases {
		if got := perm.MostPrivileged(c.in); got != c.want {
			t.Errorf("MostPrivileged(%v) = %q, want %q", c.in, got, c.want)
		}
	}
}
