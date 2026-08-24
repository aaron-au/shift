package payloadtest_test

// The engine-wide sweep behind ADR-0016: no parse or conversion failure may
// quote the value that failed. Each case feeds a distinctive marker through a
// real reader or operator on the path a customer's data actually takes, and
// asserts the resulting error does not contain it.
//
// The markers are deliberately shaped like the things that make a leak
// expensive — a card number, an email address, a medical note — because the
// question this suite answers is not "is the string absent" but "would the
// hub's database be holding a customer's data after this run".

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/aaron-au/shift/engine/format/csvf"
	"github.com/aaron-au/shift/engine/format/edi"
	"github.com/aaron-au/shift/engine/format/fixedw"
	"github.com/aaron-au/shift/engine/format/ndjson"
	"github.com/aaron-au/shift/engine/payloadtest"
	"github.com/aaron-au/shift/engine/record"
	"github.com/aaron-au/shift/engine/stream"
)

const (
	cardMarker  = "4111111111111111"
	emailMarker = "patient.zero@example-hospital.test"
	noteMarker  = "DIAGNOSIS-HIV-POSITIVE-CONFIDENTIAL"
)

// source is the reader surface every format reader satisfies.
type source interface {
	Next(context.Context) (*record.Batch, error)
	Close() error
}

// drain reads a source to exhaustion and returns the first error that is not
// io.EOF — the error a task would report.
func drain(src source) error {
	defer func() { _ = src.Close() }()
	for {
		if _, err := src.Next(context.Background()); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func TestFormatReadersDoNotQuotePayloadInErrors(t *testing.T) {
	cases := []struct {
		name    string
		marker  string
		build   func(marker string) source
		wrapped string // a fragment the message SHOULD keep, so the fix stays useful
	}{
		{
			name:   "csvf int column",
			marker: cardMarker,
			build: func(m string) source {
				return csvf.NewReader(strings.NewReader("qty\n"+m+"x\n"), csvf.ReaderOptions{
					Types: map[string]csvf.ColumnType{"qty": csvf.TypeInt},
				})
			},
			wrapped: "qty",
		},
		{
			name:   "csvf float column",
			marker: cardMarker,
			build: func(m string) source {
				return csvf.NewReader(strings.NewReader("amount\n"+m+"z\n"), csvf.ReaderOptions{
					Types: map[string]csvf.ColumnType{"amount": csvf.TypeFloat},
				})
			},
			wrapped: "amount",
		},
		{
			name:   "csvf bool column",
			marker: emailMarker,
			build: func(m string) source {
				return csvf.NewReader(strings.NewReader("active\n"+m+"\n"), csvf.ReaderOptions{
					Types: map[string]csvf.ColumnType{"active": csvf.TypeBool},
				})
			},
			wrapped: "active",
		},
		{
			name:   "csvf decimal column",
			marker: cardMarker,
			build: func(m string) source {
				return csvf.NewReader(strings.NewReader("total\n"+m+".1.2\n"), csvf.ReaderOptions{
					Types: map[string]csvf.ColumnType{"total": csvf.TypeDecimal},
				})
			},
			wrapped: "total",
		},
		{
			name:   "csvf timestamp column",
			marker: emailMarker,
			build: func(m string) source {
				return csvf.NewReader(strings.NewReader("seen\n"+m+"\n"), csvf.ReaderOptions{
					Types: map[string]csvf.ColumnType{"seen": csvf.TypeTimestamp},
				})
			},
			wrapped: "seen",
		},
		{
			name:   "fixedw int column",
			marker: cardMarker,
			build: func(m string) source {
				// The marker alone is a valid integer, so the cell carries a
				// trailing letter: the reader must reject it, and the point of
				// the case is what it says when it does.
				cell := m + "X"
				return fixedw.NewReader(strings.NewReader(cell+"\n"), fixedw.ReaderOptions{
					Columns: []fixedw.Column{{Name: "acct", Width: len(cell), Type: fixedw.TypeInt}},
				})
			},
			wrapped: "acct",
		},
		{
			name:   "fixedw temporal column",
			marker: cardMarker,
			build: func(m string) source {
				return fixedw.NewReader(strings.NewReader(m+"\n"), fixedw.ReaderOptions{
					Columns: []fixedw.Column{{Name: "born", Width: len(m), Type: fixedw.TypeDate}},
				})
			},
			wrapped: "born",
		},
		{
			name:   "fixedw zoned column",
			marker: cardMarker,
			build: func(m string) source {
				// A '.' is neither a digit nor a zoned sign character, so the
				// zoned decode rejects the cell on its final byte.
				cell := m + "."
				return fixedw.NewReader(strings.NewReader(cell+"\n"), fixedw.ReaderOptions{
					Columns: []fixedw.Column{{Name: "amt", Width: len(cell), Type: fixedw.TypeZoned}},
				})
			},
			wrapped: "amt",
		},
		{
			name:   "fixedw record longer than the layout",
			marker: noteMarker,
			build: func(m string) source {
				return fixedw.NewReader(strings.NewReader("AB"+m+"\n"), fixedw.ReaderOptions{
					Columns: []fixedw.Column{{Name: "code", Width: 2}},
				})
			},
			wrapped: "row 1",
		},
		{
			name:   "ndjson invalid number",
			marker: cardMarker,
			build: func(m string) source {
				return ndjson.NewReader(strings.NewReader(`{"card":`+m+`..7}`+"\n"), ndjson.ReaderOptions{})
			},
			wrapped: "column",
		},
		{
			name:   "ndjson unexpected character",
			marker: noteMarker,
			build: func(m string) source {
				return ndjson.NewReader(strings.NewReader(`{"note":`+m+`}`+"\n"), ndjson.ReaderOptions{})
			},
			wrapped: "column",
		},
		{
			name:   "edi not an interchange",
			marker: noteMarker,
			build: func(m string) source {
				return edi.NewReader(strings.NewReader(m+"~"), edi.ReaderOptions{})
			},
			wrapped: "interchange",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := drain(tc.build(tc.marker))
			payloadtest.AssertFree(t, err, tc.marker)
			// The other half of the contract: stripping the value must not
			// strip the diagnosis. An error naming nothing at all would pass
			// the assertion above and be useless to the author who has to fix
			// the file.
			if !strings.Contains(err.Error(), tc.wrapped) {
				t.Errorf("error no longer locates the failure: want %q in %q", tc.wrapped, err)
			}
		})
	}
}

func TestCoerceDoesNotQuotePayloadInErrors(t *testing.T) {
	kinds := []struct {
		name string
		to   record.Kind
	}{
		{"int", record.KindInt},
		{"float", record.KindFloat},
		{"bool", record.KindBool},
		{"decimal", record.KindDecimal},
		{"timestamp", record.KindTimestamp},
		{"date", record.KindDate},
		{"time", record.KindTime},
	}
	for _, k := range kinds {
		t.Run(k.name, func(t *testing.T) {
			src := recordSource(t, "ssn", emailMarker)
			_, err := stream.New(src, "src").
				Coerce(stream.CoerceRule{Field: "ssn", To: k.to}).
				Run(context.Background(), discardSink{}, "sink")
			payloadtest.AssertFree(t, err, emailMarker)
			if !strings.Contains(err.Error(), "ssn") {
				t.Errorf("error no longer names the field it rejected: %q", err)
			}
		})
	}
}

// TestParseVocabularyIsMatchable pins the second reason these are sentinels:
// a caller (ADR-0053's @verify, when it is built) needs the reason without
// parsing English out of a message.
func TestParseVocabularyIsMatchable(t *testing.T) {
	_, err := record.ParseDecimal([]byte(cardMarker + "..2"))
	if !errors.Is(err, record.ErrNotDecimal) {
		t.Errorf("ParseDecimal error is not matchable with errors.Is: %v", err)
	}
	if _, err := record.ParseTimestamp([]byte(emailMarker)); !errors.Is(err, record.ErrNotTimestamp) {
		t.Errorf("ParseTimestamp error is not matchable with errors.Is: %v", err)
	}
	if _, err := record.ParseDate([]byte(emailMarker)); !errors.Is(err, record.ErrNotDate) {
		t.Errorf("ParseDate error is not matchable with errors.Is: %v", err)
	}
	if _, err := record.ParseTimeOfDay([]byte(emailMarker)); !errors.Is(err, record.ErrNotTime) {
		t.Errorf("ParseTimeOfDay error is not matchable with errors.Is: %v", err)
	}
}

// recordSource yields one batch holding a single {key: value} record.
func recordSource(t *testing.T, key, value string) stream.Source {
	t.Helper()
	b := record.NewBatch()
	bld := b.Builder()
	bld.BeginMap()
	bld.KeyLiteral(key)
	bld.StringLiteral(value)
	bld.EndMap()
	b.Append(bld.Finish())
	return &oneBatch{b: b}
}

type oneBatch struct {
	b    *record.Batch
	done bool
}

func (s *oneBatch) Next(context.Context) (*record.Batch, error) {
	if s.done {
		return nil, io.EOF
	}
	s.done = true
	return s.b, nil
}

func (s *oneBatch) Close() error { return nil }

type discardSink struct{}

func (discardSink) Write(context.Context, *record.Batch) error { return nil }
func (discardSink) Close() error                               { return nil }
