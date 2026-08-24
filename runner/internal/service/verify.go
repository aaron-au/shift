package service

import (
	"fmt"
	"sort"

	"github.com/aaron-au/shift/engine/record"
	"github.com/aaron-au/shift/engine/schema"
	"github.com/aaron-au/shift/pkg/flowdoc"
	"github.com/aaron-au/shift/runner/internal/task"
)

// Record verification (ADR-0053): a router whose predicate is a schema.
//
// Everything structural is already the router's — two arms, first-match, exact
// record conservation (the property TC-005's generative topologies assert).
// What this file adds is the predicate and the ACCOUNT: how many records
// passed, how many were rejected, and under which rule.

// verifyArms are the branch indices compileVerify partitions into. The order
// matches Step.dataSuccessors for a verify node, which is where the plan's
// successor list comes from.
const (
	verifyArmValid   = 0
	verifyArmInvalid = 1
)

// maxDistinctReasons bounds the reason table.
//
// A schema with fixed properties has a fixed number of (path, rule) pairs, so
// the report is normally bounded by the SCHEMA and not by the traffic — a
// million rejections produce the same report as ten. `additionalProperties`
// and array items break that: their paths come from the DATA, so a hostile or
// merely wide input could otherwise mint an unbounded set of distinct paths.
// Past the cap the counts keep accruing under a single overflow row, so the
// totals stay true and only the breakdown is lossy (ADR-0053 §6).
const maxDistinctReasons = 64

// verifyCounter accumulates the per-step account of one verify node.
//
// It is written from the fan-out driver's own goroutine — the match function
// runs inline on the record path, one record at a time — so it needs no lock.
type verifyCounter struct {
	in       int64
	passed   int64
	rejected int64
	// reasons counts (field path, failed rule) pairs. Both are METADATA: a
	// field name and a JSON Schema keyword. The violation's MESSAGE is not,
	// because it quotes the value that failed, so it is never carried here —
	// this report travels to the hub, which holds no payload (ADR-0016,
	// TC-036).
	reasons  map[task.VerifyReason]int64
	overflow int64
	// scratch is reused across records so validating a rejected record
	// allocates nothing per record beyond the violations themselves.
	scratch []schema.Violation
}

// compileVerify builds the node's match function and its counter.
//
// The schema is compiled ONCE, here at plan build (ADR-0053 §5, and the same
// rule ADR-0004 states for record.Path). Per-record cost is evaluation only.
func compileVerify(n *flowdoc.Step) (func(record.Value) int, *verifyCounter, error) {
	sch, err := n.VerifySchema()
	if err != nil {
		// Unreachable for a validated document — the hub compiles the same
		// schema at publish — but a runner that trusted that and got it wrong
		// would reject 100% of records, which looks exactly like the supplier
		// having broken their contract. Failing the plan says the true thing.
		return nil, nil, fmt.Errorf("service: verify step %q: %w", n.ID, err)
	}
	vc := &verifyCounter{reasons: make(map[task.VerifyReason]int64)}
	return func(v record.Value) int {
		vc.in++
		vc.scratch = sch.Validate(v, vc.scratch[:0])
		if len(vc.scratch) == 0 {
			vc.passed++
			return verifyArmValid
		}
		vc.rejected++
		vc.count(vc.scratch)
		return verifyArmInvalid
	}, vc, nil
}

// count folds one record's violations into the reason table. A record failing
// three rules contributes to three reasons and to ONE rejection, so the
// rejection total stays a record count.
func (c *verifyCounter) count(vs []schema.Violation) {
	for _, v := range vs {
		r := task.VerifyReason{Path: v.Path, Rule: v.Rule}
		if _, seen := c.reasons[r]; !seen && len(c.reasons) >= maxDistinctReasons {
			c.overflow++
			continue
		}
		c.reasons[r]++
	}
}

// report renders the counter as the step's verification report, reasons
// ordered most-frequent first so the top line is the one worth acting on.
func (c *verifyCounter) report(stepID string) *task.VerifyReport {
	rep := &task.VerifyReport{
		Step:     stepID,
		In:       c.in,
		Passed:   c.passed,
		Rejected: c.rejected,
		Overflow: c.overflow,
	}
	for r, n := range c.reasons {
		rep.Reasons = append(rep.Reasons, task.VerifyReasonCount{VerifyReason: r, Count: n})
	}
	sort.Slice(rep.Reasons, func(i, j int) bool {
		a, b := rep.Reasons[i], rep.Reasons[j]
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		if a.Path != b.Path {
			return a.Path < b.Path
		}
		return a.Rule < b.Rule
	})
	return rep
}
