package sdk_test

import (
	"strings"
	"testing"

	"github.com/aaron-au/shift/sdk"
)

// The capability is a security decision made by parsing a string, so the parse
// is the security boundary. Both directions matter: a spelling an operator
// actually writes has to WORK (or they will reach for something worse), and
// everything else has to fail closed — including the cases that look truthy to
// a lazy implementation.
func TestOnlyAnExplicitGrantPermitsLocalEgress(t *testing.T) {
	cases := map[string]struct {
		value string
		want  bool
	}{
		"one":                   {"1", true},
		"true":                  {"true", true},
		"TRUE":                  {"TRUE", true},
		"True":                  {"True", true},
		"padded":                {"  true  ", true},
		"padded one":            {" 1 ", true},
		"empty":                 {"", false},
		"whitespace":            {"   ", false},
		"zero":                  {"0", false},
		"false":                 {"false", false},
		"FALSE":                 {"FALSE", false},
		"off":                   {"off", false},
		"no":                    {"no", false},
		"yes is not a grant":    {"yes", false},
		"on is not a grant":     {"on", false},
		"garbage":               {"¯\\_(ツ)_/¯", false},
		"truthy looking prefix": {"true-ish", false},
		"embedded":              {"not true", false},
		"numeric":               {"2", false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Setenv(sdk.EnvAllowLocalEgress, tc.value)
			if got := sdk.LocalEgressAllowed(); got != tc.want {
				t.Errorf("LocalEgressAllowed() with %q = %v, want %v", tc.value, got, tc.want)
			}
		})
	}
}

// Unset is the case that decides what an untouched deployment does, and it is
// not covered by the table above: t.Setenv can only set a value, never remove
// one. A default of "permitted" would mean every deployment that never heard of
// this variable ships with the escape hatch open.
func TestAnUnsetCapabilityIsNotAGrant(t *testing.T) {
	t.Setenv(sdk.EnvAllowLocalEgress, "1") // ensure the restore below is exercised
	t.Setenv(sdk.EnvAllowLocalEgress, "")  // the closest testing gives us to unset
	if sdk.LocalEgressAllowed() {
		t.Fatal("an empty capability read as a grant; a deployment that never set it would " +
			"ship with every connector's network guard defeatable from a flow document")
	}
	if err := sdk.RequireLocalEgress("demo", true); err == nil {
		t.Fatal("allow_local was accepted with no deployment grant")
	}
}

func TestRequireLocalEgressOnlyObjectsWhenTheDocumentAsks(t *testing.T) {
	t.Setenv(sdk.EnvAllowLocalEgress, "")

	// Not asking is always fine: the network guard stays on, which is the
	// default posture and needs no permission.
	if err := sdk.RequireLocalEgress("demo", false); err != nil {
		t.Errorf("a document that does not set allow_local was refused: %v", err)
	}

	err := sdk.RequireLocalEgress("demo", true)
	if err == nil {
		t.Fatal("allow_local accepted without the deployment capability")
	}
	// The error has one job beyond refusing: telling an operator the exact
	// thing to change. A refusal that does not name the variable sends them to
	// the source.
	if !strings.Contains(err.Error(), sdk.EnvAllowLocalEgress) {
		t.Errorf("error does not name the deployment variable: %v", err)
	}
	if !strings.HasPrefix(err.Error(), "demo: ") {
		t.Errorf("error does not carry the connector's name: %v", err)
	}

	// With the grant, the same document passes. Without this half the gate
	// could be a hardcoded refusal and every test above would still pass.
	t.Setenv(sdk.EnvAllowLocalEgress, "1")
	if err := sdk.RequireLocalEgress("demo", true); err != nil {
		t.Errorf("allow_local refused despite the deployment grant: %v", err)
	}
}
