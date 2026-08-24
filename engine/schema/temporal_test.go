package schema_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/engine/format/ndjson"
	"github.com/aaron-au/shift/engine/record"
	"github.com/aaron-au/shift/engine/schema"
)

// The temporal kinds are payload kinds, not document kinds.
//
// This package began as the validator for control-plane documents, which arrive
// as JSON and therefore only ever hold the JSON kinds. ADR-0053 then put it on
// the DATA path: a `verify` router compiles a schema once and evaluates it
// against every record flowing through the step
// (runner/internal/service/verify.go). Records do not come only from JSON — a
// CSV or fixed-width source with a timestamp/date/time column emits
// KindTimestamp, KindDate and KindTime natively (engine/format/{csvf,fixedw}),
// and ADR-0051 made those first-class kinds.
//
// THE property, and the one worth pinning rather than any individual verdict:
// a record must get the SAME verdict as its own JSON rendering. The schema
// author wrote the schema against the shape they saw on the wire, and JSON has
// no temporal type, so the writer emits RFC 3339 / ISO 8601 strings. If the
// native kind were judged differently, an identical feed would pass through
// NDJSON and be rejected wholesale coming from CSV — for no reason the author
// could see in either the data or the schema.
func TestATemporalRecordGetsTheSameVerdictAsItsJSONRendering(t *testing.T) {
	ts := record.TimestampAt(time.Date(2026, time.August, 12, 9, 30, 0, 0, time.UTC))
	day := record.DateOf(2026, time.August, 12)
	clock := record.TimeOfDay(int64(9*time.Hour + 30*time.Minute))

	schemas := []string{
		`{"type":"string"}`,
		`{"type":"string","format":"date-time"}`,
		`{"type":"string","format":"date"}`,
		`{"type":"string","format":"time"}`,
		`{"type":"string","pattern":"^2026-"}`,
		`{"type":"string","pattern":"^09:"}`,
		`{"type":"string","minLength":5}`,
		`{"type":"string","maxLength":4}`,
		`{"type":"number"}`,
		`{"type":"integer"}`,
		`{"type":["string","null"]}`,
	}
	values := []struct {
		name string
		v    record.Value
	}{
		{"timestamp", ts},
		{"date", day},
		{"time", clock},
	}

	for _, src := range schemas {
		s := mustCompile(t, src)
		for _, val := range values {
			t.Run(val.name+" against "+src, func(t *testing.T) {
				native := rules(s.Validate(oneTemporalField(t, val.v), nil))
				rendered := rules(s.Validate(throughJSON(t, val.v), nil))
				if native != rendered {
					t.Fatalf("the native kind and its own JSON rendering disagree:\n  native:   %s\n  via JSON: %s",
						native, rendered)
				}
			})
		}
	}
}

// The corollary, and the reason the fix is not simply "let every temporal kind
// through the type gate": a format that is accepted but not CHECKED is the
// silent-promise failure this package exists to avoid (see formatKind's own doc
// comment). The kinds are asserted against their canonical text, so a date
// under {"format":"date-time"} is a violation and not a pass.
func TestTemporalKindsAreAssertedAgainstTheirCanonicalText(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		value  record.Value
		want   string // "" means the value must pass
	}{
		{
			name:   "a date satisfies the format written for it",
			schema: `{"type":"string","format":"date"}`,
			value:  record.DateOf(2026, time.August, 12),
		},
		{
			name:   "an instant satisfies the format written for it",
			schema: `{"type":"string","format":"date-time"}`,
			value:  record.TimestampAt(time.Date(2026, time.August, 12, 9, 30, 0, 0, time.UTC)),
		},
		{
			name:   "a bare date is not an RFC 3339 instant",
			schema: `{"type":"string","format":"date-time"}`,
			value:  record.DateOf(2026, time.August, 12),
			want:   schema.RuleFormat,
		},
		{
			name:   "an instant is not a bare date",
			schema: `{"type":"string","format":"date"}`,
			value:  record.TimestampAt(time.Date(2026, time.August, 12, 9, 30, 0, 0, time.UTC)),
			want:   schema.RuleFormat,
		},
		{
			// KindTime carries no zone by construction, and JSON Schema's `time`
			// is RFC 3339 full-time, which requires one. So this fails — and it
			// fails identically for the string "09:30:00" a writer would emit,
			// which is what makes it a property of the format and not of the
			// kind. The test is here so that stays deliberate.
			name:   "a zone-less time is not RFC 3339 full-time",
			schema: `{"type":"string","format":"time"}`,
			value:  record.TimeOfDay(int64(9*time.Hour + 30*time.Minute)),
			want:   schema.RuleFormat,
		},
		{
			name:   "a pattern matches the rendered text",
			schema: `{"type":"string","pattern":"^2026-"}`,
			value:  record.DateOf(2026, time.August, 12),
		},
		{
			name:   "a pattern that does not match the rendered text fails",
			schema: `{"type":"string","pattern":"^2025-"}`,
			value:  record.DateOf(2026, time.August, 12),
			want:   schema.RulePattern,
		},
		{
			name:   "maxLength counts the rendered text",
			schema: `{"type":"string","maxLength":4}`,
			value:  record.DateOf(2026, time.August, 12), // "2026-08-12" is 10
			want:   schema.RuleMaxLength,
		},
		{
			name:   "a temporal kind is still not a number",
			schema: `{"type":"number"}`,
			value:  record.DateOf(2026, time.August, 12),
			want:   schema.RuleType,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := mustCompile(t, tc.schema).Validate(tc.value, nil)
			switch {
			case tc.want == "" && len(got) != 0:
				t.Fatalf("expected the value to satisfy %s, got %v", tc.schema, got)
			case tc.want == "":
			case len(got) != 1:
				t.Fatalf("expected exactly one %s violation, got %v", tc.want, got)
			case got[0].Rule != tc.want:
				t.Fatalf("expected rule %q, got %q (%s)", tc.want, got[0].Rule, got[0].Message)
			}
		})
	}
}

// A temporal value renders its text to be asserted, so the no-allocation
// guarantee has to be restated for the kinds that take that path: the schema is
// evaluated once per record on a verify step (ADR-0053 §5), so a scratch buffer
// that escaped would put an allocation on the per-record path.
//
// The rendering buffer is a stack array and stays one, EXCEPT under `pattern`:
// regexp's Match leaks its argument to the heap, which forces the buffer out
// with it. That is one 40-byte allocation per record, and only for a temporal
// field with a pattern — pinned here so it cannot silently become more, and so
// the zero-allocation claim for every other keyword cannot silently become
// less.
func TestValidatingATemporalValueDoesNotAllocate(t *testing.T) {
	v := record.DateOf(2026, time.August, 12)
	out := make([]schema.Violation, 0, 4)
	run := func(t *testing.T, src string, want float64) {
		t.Helper()
		s := mustCompile(t, src)
		got := testing.AllocsPerRun(200, func() { out = s.Validate(v, out[:0]) })
		if len(out) != 0 {
			t.Fatalf("the value should satisfy %s: %v", src, out)
		}
		if got != want {
			t.Fatalf("validating %s allocated %.1f times per run, want %.0f", src, got, want)
		}
	}

	t.Run("format and length assertions are free", func(t *testing.T) {
		run(t, `{"type":"string","format":"date","minLength":10,"maxLength":10}`, 0)
	})
	t.Run("a pattern costs the rendering buffer", func(t *testing.T) {
		run(t, `{"type":"string","pattern":"^2026-"}`, 1)
	})
}

// rules renders a verdict as a comparable string: the rules that fired, not the
// messages, because the messages quote the value and the two paths hold the
// same value in different forms.
func rules(vs []schema.Violation) string {
	if len(vs) == 0 {
		return "(valid)"
	}
	names := make([]string, len(vs))
	for i, v := range vs {
		names[i] = v.Path + ":" + v.Rule
	}
	return strings.Join(names, ", ")
}

// oneTemporalBatch wraps v in a one-record batch, built through the real
// Builder rather than a hand-assembled Value.
func oneTemporalBatch(t *testing.T, v record.Value) *record.Batch {
	t.Helper()
	batch := record.NewBatch()
	b := batch.Builder()
	b.BeginMap()
	b.KeyLiteral("v")
	b.Value(v)
	b.EndMap()
	batch.Append(b.Finish())
	return batch
}

func oneTemporalField(t *testing.T, v record.Value) record.Value {
	t.Helper()
	return oneTemporalBatch(t, v).Record(0)
}

// throughJSON writes the record with the REAL ndjson writer and reads it back
// with the real reader, so the comparison is against the rendering a downstream
// consumer would actually see rather than a hand-written approximation of it.
func throughJSON(t *testing.T, v record.Value) record.Value {
	t.Helper()
	var buf bytes.Buffer
	w := ndjson.NewWriter(&buf)
	if err := w.Write(context.Background(), oneTemporalBatch(t, v)); err != nil {
		t.Fatalf("writing the record as JSON: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("closing the writer: %v", err)
	}
	return parse(t, buf.String())
}
