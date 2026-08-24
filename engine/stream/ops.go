package stream

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aaron-au/shift/engine/record"
)

// ProjectField maps a source path to an output field name.
type ProjectField struct {
	// Out is the output field name; empty uses the path's leaf name.
	Out string
	// From locates the source value; missing paths project null.
	From record.Path
}

// Project rebuilds each record as a flat map of the given fields, in order.
// Values are referenced, not copied — they stay backed by the same batch.
func (p *Pipeline) Project(fields ...ProjectField) *Pipeline {
	keys := make([][]byte, len(fields))
	for i, f := range fields {
		name := f.Out
		if name == "" {
			name = f.From.LeafName()
		}
		if name == "" {
			return p.fail(fmt.Errorf("stream: project field %d (%s) needs an output name", i, f.From))
		}
		keys[i] = []byte(name)
	}
	return p.Apply("project", func(_ context.Context, b *record.Batch) (*record.Batch, error) {
		recs := b.Records()
		bld := b.Builder()
		for i, rec := range recs {
			bld.BeginMap()
			for j, f := range fields {
				bld.KeyNoCopy(keys[j]) // stable for the pipeline lifetime
				if v, ok := f.From.Get(rec); ok {
					bld.Value(v)
				} else {
					bld.Null()
				}
			}
			bld.EndMap()
			recs[i] = bld.Finish()
		}
		return b, nil
	})
}

// Tap passes every batch through untouched.
//
// It exists so a step can be OBSERVED without being changed: the pipeline
// stamps each operator with its step id, and the sampler keys on that, so an
// identity operator is what turns "sample here" into a thing the engine can
// name (ADR-0048 §5, @probe).
//
// It is the only operator whose purpose is to do nothing, which is worth
// stating: a reader finding it in a profile should know the cost is one batch
// hand-off and not look for the missing transform.
func (p *Pipeline) Tap() *Pipeline {
	return p.Apply("tap", func(_ context.Context, b *record.Batch) (*record.Batch, error) {
		return b, nil
	})
}

// Filter keeps records where pred returns true, compacting in place.
func (p *Pipeline) Filter(name string, pred func(record.Value) bool) *Pipeline {
	return p.Apply(name, func(_ context.Context, b *record.Batch) (*record.Batch, error) {
		recs := b.Records()
		kept := recs[:0]
		for _, rec := range recs {
			if pred(rec) {
				kept = append(kept, rec)
			}
		}
		b.SetRecords(kept)
		return b, nil
	})
}

// CoerceRule converts a top-level field to a target kind.
type CoerceRule struct {
	Field string
	To    record.Kind
}

// Coerce converts top-level fields to target kinds in place. Null values
// pass through untouched; a value that cannot convert is an error tagged
// with the operator (OpError) so the runner can route it to the step's
// onFailure handler (ADR-0013).
func (p *Pipeline) Coerce(rules ...CoerceRule) *Pipeline {
	return p.Apply("coerce", func(_ context.Context, b *record.Batch) (*record.Batch, error) {
		bld := b.Builder()
		for _, rec := range b.Records() {
			if rec.Kind() != record.KindMap {
				return nil, fmt.Errorf("coerce: record is %v, want map", rec.Kind())
			}
			for i := range rec.Len() {
				key := rec.KeyAt(i)
				for _, r := range rules {
					if string(key) != r.Field {
						continue
					}
					nv, err := coerceValue(bld, rec.Index(i), r.To)
					if err != nil {
						return nil, fmt.Errorf("coerce %s: %w", r.Field, err)
					}
					rec.SetIndex(i, nv)
				}
			}
		}
		return b, nil
	})
}

// coerceValue converts one value to the requested kind. A failure names the
// kind and never the value: the value is payload, and this error is wrapped
// with the field name by the caller and reported to the hub, which never
// holds payload. record/parseerr.go carries the full reasoning.
func coerceValue(bld *record.Builder, v record.Value, to record.Kind) (record.Value, error) {
	if v.IsNull() || v.Kind() == to {
		return v, nil
	}
	//exhaustive:ignore
	// A coercion TABLE: the arms are the supported (from, to) pairs and every
	// unlisted pair falls through to the "unsupported coercion" error at the end of
	// the function. Same for the inner switches below.
	switch to {
	case record.KindInt:
		//exhaustive:ignore
		// See the outer switch: an unlisted source kind is an unsupported coercion.
		switch v.Kind() {
		case record.KindFloat:
			return record.Int(int64(v.Float())), nil
		case record.KindDecimal:
			// Truncates toward zero, like the float case above. A decimal
			// asked to become an int is being told its fraction is unwanted.
			return record.Int(int64(v.Float())), nil
		case record.KindString:
			n, err := strconv.ParseInt(v.String(), 10, 64)
			if err != nil {
				return record.Value{}, record.ErrNotInt
			}
			return record.Int(n), nil
		case record.KindBool:
			if v.Bool() {
				return record.Int(1), nil
			}
			return record.Int(0), nil
		}
	case record.KindFloat:
		//exhaustive:ignore
		// See the outer switch: an unlisted source kind is an unsupported coercion.
		switch v.Kind() {
		case record.KindInt, record.KindDecimal:
			return record.Float(v.Float()), nil // widening a decimal here is the caller's stated intent
		case record.KindString:
			f, err := strconv.ParseFloat(v.String(), 64)
			if err != nil {
				return record.Value{}, record.ErrNotFloat
			}
			return record.Float(f), nil
		}
	case record.KindDecimal:
		//exhaustive:ignore
		// See the outer switch: an unlisted source kind is an unsupported coercion.
		switch v.Kind() {
		case record.KindInt:
			return record.Decimal(v.Int(), 0), nil // exact: an int is a decimal at scale 0
		case record.KindString, record.KindBytes:
			d, err := record.ParseDecimal(v.Bytes())
			if err != nil {
				return record.Value{}, err
			}
			return d, nil
		case record.KindFloat:
			// There is no exact decimal for most floats, so this recovers the
			// shortest decimal that round-trips the float — the same digits
			// the float would print. It cannot undo precision the value lost
			// before it arrived; declaring the field a decimal at its source
			// is what avoids that (ADR-0051 §5).
			var buf [32]byte
			text := strconv.AppendFloat(buf[:0], v.Float(), 'f', -1, 64)
			d, err := record.ParseDecimal(text)
			if err != nil {
				return record.Value{}, fmt.Errorf("cannot represent this float as a decimal: %w", err)
			}
			return d, nil
		}
	case record.KindTimestamp:
		//exhaustive:ignore
		// See the outer switch: an unlisted source kind is an unsupported coercion.
		switch v.Kind() {
		case record.KindString, record.KindBytes:
			return record.ParseTimestamp(v.Bytes())
		case record.KindInt:
			// Epoch numbers are common but their unit is not written down, and
			// guessing seconds where the source meant milliseconds is a
			// 1000-fold error that looks like a plausible date.
			return record.Value{}, errors.New("cannot coerce an int to a timestamp: the epoch unit is ambiguous; parse from text instead")
		}
	case record.KindDate:
		//exhaustive:ignore
		// See the outer switch: an unlisted source kind is an unsupported coercion.
		switch v.Kind() {
		case record.KindString, record.KindBytes:
			return record.ParseDate(v.Bytes())
		case record.KindTimestamp:
			// The date as the timestamp's own offset sees it, not as UTC does.
			return record.DateAt(v.AsTime()), nil
		}
	case record.KindTime:
		//exhaustive:ignore
		// See the outer switch: an unlisted source kind is an unsupported coercion.
		switch v.Kind() {
		case record.KindString, record.KindBytes:
			return record.ParseTimeOfDay(v.Bytes())
		case record.KindTimestamp:
			t := v.AsTime()
			h, m, s := t.Clock()
			return record.TimeOfDay(int64(h)*int64(time.Hour) + int64(m)*int64(time.Minute) +
				int64(s)*int64(time.Second) + int64(t.Nanosecond())), nil
		}
	case record.KindBool:
		if v.Kind() == record.KindString {
			switch v.String() {
			case "true", "1":
				return record.Bool(true), nil
			case "false", "0":
				return record.Bool(false), nil
			}
			return record.Value{}, record.ErrNotBool
		}
	case record.KindString:
		bld.BeginList() // scratch container so the builder owns the arena copy
		//exhaustive:ignore
		// The arms are every kind with a text rendering; the default reports the rest.
		switch v.Kind() {
		case record.KindInt:
			// Appended into a stack buffer, not FormatInt: FormatInt returns a
			// fresh Go string for anything outside its small-int cache, which
			// was one allocation PER RECORD on a hot operator — measured, and
			// caught by TestCoerceToTextDoesNotAllocate (TC-006). The exact-kind
			// arm below always did it this way; this arm was the odd one out.
			var buf [24]byte
			bld.String(strconv.AppendInt(buf[:0], v.Int(), 10))
		case record.KindFloat:
			var buf [32]byte
			bld.String(strconv.AppendFloat(buf[:0], v.Float(), 'g', -1, 64))
		case record.KindDecimal, record.KindTimestamp, record.KindDate, record.KindTime:
			// One canonical rendering, shared with the format writers, so a
			// coerced string and a written field never disagree.
			var buf [40]byte
			bld.String(v.AppendText(buf[:0]))
		case record.KindBool:
			bld.StringLiteral(strconv.FormatBool(v.Bool()))
		case record.KindBytes:
			bld.Value(v) // representation change only
			bld.EndList()
			lst := bld.Finish()
			return lst.Index(0), nil
		default:
			bld.EndList()
			bld.Finish()
			return record.Value{}, fmt.Errorf("cannot render %v as string", v.Kind())
		}
		bld.EndList()
		lst := bld.Finish()
		return lst.Index(0), nil
	}
	return record.Value{}, fmt.Errorf("unsupported coercion %v -> %v", v.Kind(), to)
}

// Flatten replaces nested maps with dotted top-level keys (lists are left
// intact). E.g. {"a":{"b":1}} with sep "." becomes {"a.b":1}.
func (p *Pipeline) Flatten(sep string) *Pipeline {
	// One shared key buffer; nesting levels truncate back to their prefix
	// length, so flattening allocates nothing on the steady state.
	var keyScratch []byte
	var flatten func(bld *record.Builder, prefixLen int, v record.Value)
	flatten = func(bld *record.Builder, prefixLen int, v record.Value) {
		for i := range v.Len() {
			keyScratch = keyScratch[:prefixLen]
			if prefixLen > 0 {
				keyScratch = append(keyScratch, sep...)
			}
			keyScratch = append(keyScratch, v.KeyAt(i)...)
			child := v.Index(i)
			if child.Kind() == record.KindMap {
				flatten(bld, len(keyScratch), child)
				continue
			}
			bld.Key(keyScratch) // copied into the batch arena
			bld.Value(child)
		}
	}
	return p.Apply("flatten", func(_ context.Context, b *record.Batch) (*record.Batch, error) {
		recs := b.Records()
		bld := b.Builder()
		for i, rec := range recs {
			if rec.Kind() != record.KindMap {
				return nil, fmt.Errorf("flatten: record is %v, want map", rec.Kind())
			}
			bld.BeginMap()
			flatten(bld, 0, rec)
			bld.EndMap()
			recs[i] = bld.Finish()
		}
		return b, nil
	})
}
