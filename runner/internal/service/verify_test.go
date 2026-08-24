package service

// ADR-0053 in one sentence: a single bad record should not have to destroy a
// run, and the customer should be able to see exactly how the data was wrong —
// without the platform storing any of it.
//
// TC-025 is the first half (the run survives, and the rejects go where the
// author said), TC-026 the second (the account is counts and reasons, never
// values). Both are asserted here against a real execution rather than against
// the predicate in isolation, because the property that matters is what the
// TASK ends up saying.

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/aaron-au/shift/pkg/flowdoc"
	"github.com/aaron-au/shift/runner/internal/task"
)

// orderSchema requires an id and a positive amount, and constrains currency to
// a known set — one structural rule and two semantic ones, which is the mix
// ADR-0053 §4 says a real schema carries.
const orderSchema = `{
  "type": "object",
  "required": ["id", "amount"],
  "properties": {
    "id": {"type": "integer"},
    "amount": {"type": "number", "minimum": 0},
    "currency": {"type": "string", "enum": ["AUD", "USD"]}
  }
}`

// verifyDoc is @webhook → verify → {valid: @discard, invalid: @discard}.
//
// Both arms are @discard so the test asserts the ACCOUNT rather than a
// destination's contents; where rejects really go is the author's choice and
// an ordinary edge to an ordinary sink.
func verifyDoc(name, schema string) *flowdoc.Document {
	return &flowdoc.Document{
		Name:  name,
		Start: "src",
		Steps: []flowdoc.Step{
			{ID: "src", Op: flowdoc.Op{Type: "source"}, Connector: flowdoc.WebhookSource, Action: "ndjson", OnComplete: "check"},
			{ID: "check", Op: flowdoc.Op{Type: flowdoc.VerifyType}, Schema: json.RawMessage(schema), Valid: "good", Invalid: "bad"},
			{ID: "good", Op: flowdoc.Op{Type: "sink"}, Connector: flowdoc.DiscardSink},
			{ID: "bad", Op: flowdoc.Op{Type: "sink"}, Connector: flowdoc.DiscardSink},
		},
	}
}

// TestABadRecordDoesNotDestroyTheRun is TC-025. Before @verify, one malformed
// record failed its step, which failed the flow, which dead-lettered the whole
// batch — the customer's stated need ("recover/ignore invalid data") had no
// answer that did not involve losing the good records too.
func TestABadRecordDoesNotDestroyTheRun(t *testing.T) {
	svc := newBuiltinService(t, Options{})
	tk, err := svc.RunSync(verifyDoc("verify-survives", orderSchema), SubmitOpts{
		// Deliberately ASYMMETRIC — four pass, two are rejected — so that a
		// report which swapped its passed and rejected totals would be
		// visible. It cannot see the ROUTING being swapped: the counter
		// records what the schema said, not which arm the record took, so
		// that property belongs to TestTheRejectsGoWhereTheAuthorSaid (and
		// checking, rather than assuming, is the point).
		WebhookBody: ndjsonBody(
			`{"id":1,"amount":10,"currency":"AUD"}`,
			`{"id":2,"amount":-5,"currency":"AUD"}`, // minimum
			`{"id":3,"amount":20,"currency":"AUD"}`,
			`{"amount":30}`, // required: id
			`{"id":5,"amount":40,"currency":"USD"}`,
			`{"id":6,"amount":50,"currency":"USD"}`,
		),
	})
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != task.StateCompleted {
		t.Fatalf("state = %s (%s), want completed: a rejected record must not fail the run",
			tk.State, tk.Error)
	}

	rep := onlyVerifyReport(t, tk)
	if rep.In != 6 || rep.Passed != 4 || rep.Rejected != 2 {
		t.Fatalf("in/passed/rejected = %d/%d/%d, want 6/4/2", rep.In, rep.Passed, rep.Rejected)
	}
	// Conservation, the property a router already guarantees and that this node
	// inherits: nothing is invented and nothing evaporates.
	if rep.Passed+rep.Rejected != rep.In {
		t.Errorf("%d passed + %d rejected != %d in", rep.Passed, rep.Rejected, rep.In)
	}
}

// TestTheRejectionAccountNamesTheRuleAndNeverTheValue is TC-026.
func TestTheRejectionAccountNamesTheRuleAndNeverTheValue(t *testing.T) {
	svc := newBuiltinService(t, Options{})
	tk, err := svc.RunSync(verifyDoc("verify-reasons", orderSchema), SubmitOpts{
		WebhookBody: ndjsonBody(
			`{"id":1,"amount":-1,"currency":"AUD"}`,
			`{"id":2,"amount":-2,"currency":"AUD"}`,
			`{"id":3,"amount":5,"currency":"BITCOIN-WALLET-4111111111111111"}`,
			`{"amount":9}`,
		),
	})
	if err != nil {
		t.Fatal(err)
	}
	rep := onlyVerifyReport(t, tk)

	// Most-frequent first: two records failed `minimum` at /amount, so that is
	// the line an operator should see at the top.
	if len(rep.Reasons) != 3 {
		t.Fatalf("reasons = %+v, want three distinct (path, rule) pairs", rep.Reasons)
	}
	top := rep.Reasons[0]
	if top.Path != "/amount" || top.Rule != "minimum" || top.Count != 2 {
		t.Errorf("top reason = %+v, want /amount minimum ×2", top)
	}
	want := map[task.VerifyReason]int64{
		{Path: "/amount", Rule: "minimum"}: 2,
		{Path: "/currency", Rule: "enum"}:  1,
		{Path: "/id", Rule: "required"}:    1,
	}
	for _, got := range rep.Reasons {
		if n, ok := want[got.VerifyReason]; !ok || n != got.Count {
			t.Errorf("unexpected reason %+v", got)
		}
	}

	// The half that makes this report safe to send to the hub: a rejected
	// value never appears in it. The currency above is shaped like the thing
	// that makes a leak expensive.
	blob, err := json.Marshal(tk)
	if err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"BITCOIN-WALLET-4111111111111111", "4111111111111111"} {
		if strings.Contains(string(blob), marker) {
			t.Errorf("a rejected VALUE reached the task record, which the hub stores "+
				"durably (ADR-0016): %q", marker)
		}
	}
}

// TestTheRejectsGoWhereTheAuthorSaid is the other half of TC-025, and the one
// the counts alone cannot prove: the invalid arm is an ORDINARY edge to an
// ORDINARY sink, so the rejected records really arrive somewhere the author
// chose — no platform store, no quarantine, no retention policy (ADR-0053 §1).
//
// It also makes the counts non-vacuous. A verify node that passed everything
// through one arm would still produce a plausible-looking report; it could not
// produce a reject destination holding exactly the bad records.
func TestTheRejectsGoWhereTheAuthorSaid(t *testing.T) {
	doc := verifyDoc("verify-destination", orderSchema)
	// Valid records are dropped; the REJECTS come back to the caller, which is
	// the shape of "send bad records somewhere I can look at them".
	doc.Steps[3] = flowdoc.Step{ID: "bad", Op: flowdoc.Op{Type: "sink"}, Connector: flowdoc.ResponseSink}

	var out bytes.Buffer
	svc := newBuiltinService(t, Options{})
	tk, err := svc.RunSync(doc, SubmitOpts{
		WebhookBody: ndjsonBody(
			`{"id":1,"amount":10,"currency":"AUD"}`,
			`{"id":2,"amount":-5,"currency":"AUD"}`,
			`{"id":3,"amount":20,"currency":"AUD"}`,
		),
		Response: &out,
	})
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != task.StateCompleted {
		t.Fatalf("state = %s (%s)", tk.State, tk.Error)
	}
	lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("reject destination received %d records (%q), want the one bad record",
			len(lines), out.String())
	}
	if !strings.Contains(lines[0], `"id":2`) {
		t.Errorf("reject destination received %q, want the record that failed", lines[0])
	}
	// And the good records did NOT go there: a partition, not a broadcast.
	if strings.Contains(out.String(), `"id":1`) || strings.Contains(out.String(), `"id":3`) {
		t.Errorf("a valid record reached the reject destination: %q", out.String())
	}
}

// A schema whose paths come from the DATA can mint unbounded distinct reasons.
// The breakdown is capped; the TOTALS must stay exact, because a truncated
// table that reads as complete is worse than one that admits it.
func TestTheReasonBreakdownIsCappedButTheTotalsAreNot(t *testing.T) {
	// Every additional property is a violation at its own path.
	const strictSchema = `{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}`
	lines := make([]string, 0, maxDistinctReasons*2)
	for i := range maxDistinctReasons * 2 {
		lines = append(lines, `{"id":1,"f`+itoa(i)+`":true}`)
	}
	svc := newBuiltinService(t, Options{})
	tk, err := svc.RunSync(verifyDoc("verify-overflow", strictSchema), SubmitOpts{
		WebhookBody: ndjsonBody(lines...),
	})
	if err != nil {
		t.Fatal(err)
	}
	rep := onlyVerifyReport(t, tk)

	if rep.In != int64(len(lines)) || rep.Rejected != int64(len(lines)) {
		t.Fatalf("in/rejected = %d/%d, want %d each", rep.In, rep.Rejected, len(lines))
	}
	if len(rep.Reasons) > maxDistinctReasons {
		t.Errorf("breakdown holds %d reasons, above the %d cap", len(rep.Reasons), maxDistinctReasons)
	}
	if rep.Overflow == 0 {
		t.Error("nothing was recorded as dropped; a silently truncated breakdown " +
			"reads as a complete one")
	}
	if int64(len(rep.Reasons))+rep.Overflow != int64(len(lines)) {
		t.Errorf("%d counted + %d overflow != %d violations", len(rep.Reasons), rep.Overflow, len(lines))
	}
}

// A record failing three rules is ONE rejection and three reasons — otherwise
// "rejected" stops being a record count and the arms stop adding up.
func TestARecordFailingSeveralRulesIsOneRejection(t *testing.T) {
	svc := newBuiltinService(t, Options{})
	tk, err := svc.RunSync(verifyDoc("verify-multi", orderSchema), SubmitOpts{
		WebhookBody: ndjsonBody(`{"amount":-1,"currency":"XXX"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	rep := onlyVerifyReport(t, tk)
	if rep.In != 1 || rep.Rejected != 1 || rep.Passed != 0 {
		t.Fatalf("in/passed/rejected = %d/%d/%d, want 1/0/1", rep.In, rep.Passed, rep.Rejected)
	}
	var reasons int64
	for _, r := range rep.Reasons {
		reasons += r.Count
	}
	if reasons != 3 {
		t.Errorf("reasons total %d, want 3 (required, minimum, enum) for one record", reasons)
	}
}

// A verify node on a flow that fails DOWNSTREAM still reports what it
// learned: "how much of it was valid" is precisely the question asked after a
// failure, and the partition had already done its work when the failure
// happened.
func TestVerificationIsReportedEvenWhenTheRunFails(t *testing.T) {
	doc := verifyDoc("verify-then-fail", orderSchema)
	doc.Steps[1].Valid = "conv"
	// The valid arm hits a coercion that cannot succeed — currency is a
	// currency code, not a number — so the run fails AFTER the records have
	// been partitioned. (A sink that fails to BIND would prove nothing: the
	// plan would never run and there would be nothing to report.)
	doc.Steps = append(doc.Steps, flowdoc.Step{
		ID: "conv",
		Op: flowdoc.Op{
			Type:  "coerce",
			Rules: []flowdoc.CoerceRule{{Field: "currency", To: "int"}},
		},
		OnComplete: "good",
	})

	svc := newBuiltinService(t, Options{})
	tk, err := svc.RunSync(doc, SubmitOpts{
		WebhookBody: ndjsonBody(`{"id":1,"amount":10,"currency":"AUD"}`, `{"id":2,"amount":-1}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != task.StateFailed {
		t.Fatalf("state = %s, want failed (the coercion cannot succeed)", tk.State)
	}
	if len(tk.Verified) == 0 {
		t.Fatal("a failed run reported no verification account, so the one question " +
			"asked after a failure has no answer")
	}
	rep := tk.Verified[0]
	if rep.In != 2 || rep.Passed != 1 || rep.Rejected != 1 {
		t.Errorf("in/passed/rejected = %d/%d/%d, want 2/1/1", rep.In, rep.Passed, rep.Rejected)
	}
}

// onlyVerifyReport returns the single expected report, failing loudly rather
// than indexing into an empty slice — a test that panics says less than one
// that explains.
func onlyVerifyReport(t *testing.T, tk task.Task) task.VerifyReport {
	t.Helper()
	if len(tk.Verified) != 1 {
		t.Fatalf("verification reports = %d, want exactly 1 (state %s, err %q)",
			len(tk.Verified), tk.State, tk.Error)
	}
	rep := tk.Verified[0]
	if rep.Step != "check" {
		t.Errorf("report names step %q, want the verify node's id", rep.Step)
	}
	return rep
}

// itoa avoids pulling strconv in for one call site in a test.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [8]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
