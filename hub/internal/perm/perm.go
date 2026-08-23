// Package perm is the hub's authorization vocabulary (ADR-0054).
//
// A route requires a PERMISSION. A role is a fixed, named set of permissions
// and is the only thing stored against a user. Nothing outside this package
// decides what a role may do, so "what can a developer do?" has exactly one
// answer and it is readable in one screen.
//
// The split is drawn where the DAMAGE differs, not where the REST resources
// do. Reading the flow list and rotating the KEK were the same privilege
// before this package existed; so were publishing a connector artifact and
// listing runners. The vocabulary is deliberately small — a permission set
// nobody can hold in their head is one nobody audits.
package perm

import "slices"

// P is one permission.
type P string

// The vocabulary. Read permissions are named "<area>:read" without exception,
// because the viewer role is defined as "every :read" and a permission that
// broke the convention would silently escape it.
const (
	FlowsRead    P = "flows:read"    // flows, graphs, reviews, schedules, webhooks
	FlowsWrite   P = "flows:write"   // deploy a draft, edit schedules and webhooks
	FlowsPublish P = "flows:publish" // promote a version — what actually runs

	ExecRead P = "exec:read" // tasks, executions, usage, stats
	ExecRun  P = "exec:run"  // execute now, enqueue, stage a test batch

	// SecretsRead is metadata only. No route returns a secret VALUE to the
	// human realm at all (ADR-0010) — the name exists so a flow author can
	// see which references resolve, not to grade access to plaintext.
	SecretsRead  P = "secrets:read"
	SecretsWrite P = "secrets:write" // write/delete a secret, rotate the KEK

	ConnectorsRead    P = "connectors:read"    // registry list/resolve, EOL and reference reports
	ConnectorsPublish P = "connectors:publish" // publish an artifact, pin, set EOL, collect

	// Fleet reads are separate from fleet administration. Seeing that a
	// runner is unhealthy is what a viewer is FOR; minting a registration
	// token or deleting a runner is not.
	RunnersRead   P = "runners:read"
	RunnersAdmin  P = "runners:admin" // registration tokens, delete, labels, tier
	GatewaysRead  P = "gateways:read"
	GatewaysAdmin P = "gateways:admin" // gateways, routes, trusted proxies, adoption

	UsersAdmin P = "users:admin" // grants and roles
	AuditRead  P = "audit:read"  // the audit log
)

// All is every permission, in a stable order. It defines the admin role and
// is what a test iterates to prove no permission was left ungranted by
// accident.
var All = []P{
	FlowsRead, FlowsWrite, FlowsPublish,
	ExecRead, ExecRun,
	SecretsRead, SecretsWrite,
	ConnectorsRead, ConnectorsPublish,
	RunnersRead, RunnersAdmin,
	GatewaysRead, GatewaysAdmin,
	UsersAdmin, AuditRead,
}

// Roles. These strings are stored in users.role and identity_grants.role and
// are constrained by a CHECK in the schema — adding one here without the
// migration produces rows the database refuses, which is the failure we want.
const (
	RoleAdmin     = "admin"
	RolePublisher = "publisher"
	RoleDeveloper = "developer"
	RoleOperator  = "operator"
	RoleViewer    = "viewer"
)

// Roles is every role, ordered LEAST privileged first. The order is load
// bearing: Rank and the most-privileged-wins rule for overlapping group
// grants both read it (ADR-0054 §2).
var Roles = []string{RoleViewer, RoleOperator, RoleDeveloper, RolePublisher, RoleAdmin}

// reads is every read permission — the viewer role, and the base of the
// others. A test asserts this equals every P ending in ":read", so a new read
// permission cannot be added without landing in the viewer role by
// construction.
// AuditRead is in here rather than reserved for operators. The audit log
// records WHO did what to which named resource and holds no values, and a
// tenant where the people who can see the flows cannot see who changed them
// is one where nobody notices a change. Withholding it would also be the
// single exception to the naming convention above, and an exception is how a
// convention stops being checkable.
var reads = []P{FlowsRead, ExecRead, SecretsRead, ConnectorsRead, RunnersRead, GatewaysRead, AuditRead}

// developer authors and tests. It deliberately excludes FlowsPublish: writing
// a flow and promoting it are different acts, and separating them is most of
// the value of having roles at all.
var developer = append(append([]P{}, reads...), FlowsWrite, ExecRun)

// operator runs the fleet but does not author. No write access to flows or
// secrets; full administration of runners and gateways.
var operator = append(append([]P{}, reads...), ExecRun, RunnersAdmin, GatewaysAdmin)

// publisher is developer plus the two promotion privileges.
var publisher = append(append([]P{}, developer...), FlowsPublish, ConnectorsPublish)

var byRole = map[string][]P{
	RoleAdmin:     All,
	RolePublisher: publisher,
	RoleDeveloper: developer,
	RoleOperator:  operator,
	RoleViewer:    reads,
}

// Of returns the permissions a role carries. An unknown role carries NONE:
// a typo in a grant, or a role written by a newer hub than this one, must
// deny rather than fall through to something permissive.
func Of(role string) []P {
	p, ok := byRole[role]
	if !ok {
		return nil
	}
	return p
}

// Has reports whether a role carries a permission.
func Has(role string, want P) bool { return slices.Contains(Of(role), want) }

// Valid reports whether a role name is one this hub knows.
func Valid(role string) bool { _, ok := byRole[role]; return ok }

// Rank orders roles by privilege for the most-privileged-wins rule applied to
// overlapping group grants (ADR-0054 §2). An unknown role ranks below every
// known one, so it can never win a comparison.
func Rank(role string) int { return slices.Index(Roles, role) }

// MostPrivileged returns the highest-ranked role among the candidates, or ""
// if none is known. Adding a group must never REMOVE access, which is what
// picking the first match would do.
func MostPrivileged(roles []string) string {
	best, bestRank := "", -1
	for _, r := range roles {
		if k := Rank(r); k > bestRank {
			best, bestRank = r, k
		}
	}
	return best
}
