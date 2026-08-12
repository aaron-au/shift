package flowdoc

// Validation for the @verify node (ADR-0053). Two of these rules are the
// design rather than hygiene, and both exist because the alternative fails
// SILENTLY:
//
//   - an invalid arm is mandatory, because "recover from bad data" with
//     nowhere to put it is "lose bad data quietly";
//   - the schema is compiled here, at publish, because a schema that cannot
//     compile and is treated as "nothing matches" rejects 100% of traffic and
//     looks exactly like the supplier having broken their contract.

import (
	"encoding/json"
	"strings"
	"testing"
)

const goodSchema = `{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}`

// verifyDocument is source → verify → {valid, invalid}, with the verify node's
// fields supplied by the caller so each case can break exactly one thing.
func verifyDocument(mutate func(*Step)) *Document {
	check := Step{
		ID:      "check",
		Op:      Op{Type: VerifyType},
		Schema:  json.RawMessage(goodSchema),
		Valid:   "good",
		Invalid: "bad",
	}
	if mutate != nil {
		mutate(&check)
	}
	return &Document{
		Name:  "verify-flow",
		Start: "src",
		Steps: []Step{
			{ID: "src", Op: Op{Type: "source"}, Connector: WebhookSource, Action: "ndjson", OnComplete: "check"},
			check,
			{ID: "good", Op: Op{Type: "sink"}, Connector: DiscardSink},
			{ID: "bad", Op: Op{Type: "sink"}, Connector: DiscardSink},
		},
	}
}

func TestVerifyNodeValidates(t *testing.T) {
	if _, err := verifyDocument(nil).Plan(); err != nil {
		t.Fatalf("a well-formed verify flow was rejected: %v", err)
	}
}

func TestVerifyRefusals(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Step)
		want   string
	}{
		{
			name:   "no invalid arm",
			mutate: func(s *Step) { s.Invalid = "" },
			// The load-bearing one. An author who wants rejects dropped wires
			// @discard, and that reads as a decision.
			want: "where rejected",
		},
		{
			name:   "no valid arm",
			mutate: func(s *Step) { s.Valid = "" },
			want:   "valid target",
		},
		{
			name:   "both arms the same",
			mutate: func(s *Step) { s.Invalid = s.Valid },
			want:   "verifies nothing",
		},
		{
			name:   "no schema",
			mutate: func(s *Step) { s.Schema = nil },
			want:   "needs a schema",
		},
		{
			name:   "schema that cannot compile",
			mutate: func(s *Step) { s.Schema = json.RawMessage(`{"type":"integer","minimum":"nope"}`) },
			want:   "verify schema",
		},
		{
			name:   "schema using a keyword this subset refuses",
			mutate: func(s *Step) { s.Schema = json.RawMessage(`{"anyOf":[{"type":"integer"}]}`) },
			want:   "verify schema",
		},
		{
			name:   "outcome edge as well as arms",
			mutate: func(s *Step) { s.OnComplete = "good" },
			want:   "onSuccess/onComplete",
		},
		{
			name:   "router fields too",
			mutate: func(s *Step) { s.Routes = []Route{{Path: "$.x", Cmp: "exists", To: "good"}} },
			want:   "only schema, valid and invalid",
		},
		{
			name:   "arm pointing nowhere",
			mutate: func(s *Step) { s.Invalid = "nosuchstep" },
			want:   "nosuchstep",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := verifyDocument(tc.mutate).Plan()
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want it to mention %q", err, tc.want)
			}
		})
	}
}

// The canvas has to be able to SHOW where rejects go — "where does bad data
// end up" answered by looking at the flow is the point of the node.
func TestVerifyEdgesAreLabelledOnTheGraph(t *testing.T) {
	g, err := verifyDocument(nil).GraphView()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, e := range g.Edges {
		if e.From == "check" {
			got[e.To] = e.Kind
		}
	}
	if got["good"] != "valid" || got["bad"] != "invalid" {
		t.Errorf("verify edges = %v, want good:valid and bad:invalid", got)
	}
}

// A verify node forces the document onto the DAG plan, exactly as any other
// fan-out does — it is a router, so it inherits the router's execution.
func TestVerifyLowersToTheDAGPlan(t *testing.T) {
	plan, err := verifyDocument(nil).Plan()
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Multi {
		t.Fatal("a verify flow did not lower to the multi-path plan")
	}
	succ := plan.Data["check"]
	if len(succ) != 2 || succ[0] != "good" || succ[1] != "bad" {
		t.Fatalf("successors = %v, want [good bad]: arm ORDER is the contract the "+
			"runner's predicate indexes into", succ)
	}
}
