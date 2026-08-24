// Package csvf streams CSV (and fixed-width-adjacent delimited data) to and
// from record batches. Parsing uses encoding/csv in ReuseRecord mode —
// battle-tested quoting semantics — and cell values land directly in batch
// arenas.
//
// Reading costs one allocation per row: encoding/csv hands back a []string, so
// the row's text exists as Go strings before it reaches the arena. That is the
// price of not re-implementing CSV quoting, and it is measured and pinned by
// the alloc tests rather than claimed. (This doc previously said "no
// per-record allocation", which was never true — TC-006 measured it.)
package csvf

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/aaron-au/shift/engine/record"
)

// ColumnType directs typed parsing of a column.
type ColumnType uint8

// Column types. Untyped columns pass through as strings.
//
// TypeDecimal and the temporal types are the declared opt-in from ADR-0051 §5:
// a CSV cell is text, so nothing about "10.10" says whether it is a float or an
// exact decimal, and only the column type can. Declaring TypeDecimal on a money
// column is what stops it round-tripping as 10.099999999999999645.
const (
	TypeString ColumnType = iota
	TypeInt
	TypeFloat
	TypeBool
	TypeDecimal
	TypeTimestamp
	TypeDate
	TypeTime
)

// Batch sizing defaults (same rationale as ndjson).
const (
	DefaultBatchRecords = 1024
	DefaultBatchBytes   = 1 << 20
	// DefaultMaxRecordBytes bounds the source bytes one row may consume, so a
	// single unterminated quoted field cannot buffer without limit. Matches
	// ndjson's DefaultMaxLineBytes: one unit of input, one bound, everywhere.
	DefaultMaxRecordBytes = 16 << 20
)

// ReaderOptions configure a Reader.
type ReaderOptions struct {
	// Comma is the field delimiter (',' when zero).
	Comma rune
	// NoHeader treats the first row as data; columns are named col0..colN.
	NoHeader bool
	// Types maps column name -> parse type. Unlisted columns are strings.
	Types map[string]ColumnType
	// LazyQuotes / TrimLeadingSpace mirror encoding/csv.
	LazyQuotes       bool
	TrimLeadingSpace bool
	BatchRecords     int
	BatchBytes       int64
	// MaxRecordBytes bounds the source bytes a single row may consume
	// (DefaultMaxRecordBytes when zero). encoding/csv has no size limit of its
	// own: an opening quote that is never closed makes it read to EOF, so an
	// endless or very large source grows one field without bound. TC-019.
	MaxRecordBytes int64
}

// Reader streams CSV rows as flat map records. It implements stream.Source;
// the returned batch is valid until the next Next or Close.
type Reader struct {
	cr     *csv.Reader
	budget *recordBudget
	opts   ReaderOptions
	batch  *record.Batch
	header []string
	types  []ColumnType
	// scratch holds the trimmed bytes of one typed cell. Reader state so the
	// exact kinds (ADR-0051 money columns above all) do not pay an allocation
	// per row just to trim (TC-006).
	scratch []byte
	started bool
	done    bool
	row     int64
}

// NewReader wraps r.
func NewReader(r io.Reader, opts ReaderOptions) *Reader {
	if opts.BatchRecords <= 0 {
		opts.BatchRecords = DefaultBatchRecords
	}
	if opts.BatchBytes <= 0 {
		opts.BatchBytes = DefaultBatchBytes
	}
	if opts.MaxRecordBytes <= 0 {
		opts.MaxRecordBytes = DefaultMaxRecordBytes
	}
	budget := &recordBudget{r: r, limit: opts.MaxRecordBytes}
	cr := csv.NewReader(budget)
	cr.ReuseRecord = true
	if opts.Comma != 0 {
		cr.Comma = opts.Comma
	}
	cr.LazyQuotes = opts.LazyQuotes
	cr.TrimLeadingSpace = opts.TrimLeadingSpace
	return &Reader{cr: cr, budget: budget, opts: opts, batch: record.NewBatch()}
}

func (r *Reader) start() error {
	r.started = true
	if r.opts.NoHeader {
		return nil // header synthesized from the first data row's width
	}
	rec, err := r.cr.Read()
	if err != nil {
		if errors.Is(err, io.EOF) {
			r.done = true
			return nil
		}
		return fmt.Errorf("csvf: header: %w", err)
	}
	r.budget.reset() // the bound is per row, not for the whole stream
	r.row++
	r.header = make([]string, len(rec))
	copy(r.header, rec) // rec is reused by encoding/csv; header must own its strings
	r.bindTypes()
	return nil
}

func (r *Reader) synthesizeHeader(width int) {
	r.header = make([]string, width)
	for i := range width {
		r.header[i] = "col" + strconv.Itoa(i)
	}
	r.bindTypes()
}

func (r *Reader) bindTypes() {
	r.types = make([]ColumnType, len(r.header))
	for i, h := range r.header {
		r.types[i] = r.opts.Types[h]
	}
}

// Next returns the next batch, or io.EOF when input is exhausted.
func (r *Reader) Next(ctx context.Context) (*record.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !r.started {
		if err := r.start(); err != nil {
			return nil, err
		}
	}
	if r.done {
		return nil, io.EOF
	}
	r.batch.Reset()
	bld := r.batch.Builder()
	for r.batch.Len() < r.opts.BatchRecords && r.batch.ArenaBytes() < r.opts.BatchBytes {
		rec, err := r.cr.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				r.done = true
				break
			}
			return nil, fmt.Errorf("csvf: %w", err)
		}
		r.budget.reset() // the bound is per row, not for the whole stream
		r.row++
		if r.header == nil {
			r.synthesizeHeader(len(rec))
		}
		if len(rec) != len(r.header) {
			return nil, fmt.Errorf("csvf: row %d has %d fields, header has %d", r.row, len(rec), len(r.header))
		}
		bld.BeginMap()
		for i, cell := range rec {
			bld.KeyLiteral(r.header[i])
			if err := r.cell(bld, r.types[i], cell); err != nil {
				return nil, fmt.Errorf("csvf: row %d column %q: %w", r.row, r.header[i], err)
			}
		}
		bld.EndMap()
		r.batch.Append(bld.Finish())
	}
	if r.batch.Len() == 0 {
		return nil, io.EOF
	}
	return r.batch, nil
}

// parseTyped parses the exact kinds. The cell is trimmed first: a fixed-width
// export padded into CSV is common, and " 10.10 " is the same amount as
// "10.10" — whereas a trailing space would make the parse fail for a reason
// the author cannot see in their spreadsheet.
func parseTyped(scratch *[]byte, t ColumnType, cell string) (record.Value, error) {
	*scratch = append((*scratch)[:0], strings.TrimSpace(cell)...)
	s := *scratch
	//exhaustive:ignore
	// A parse table for the exact kinds only; the string/int/float/bool types are
	// handled by the caller and never reach here, and the default says so.
	switch t {
	case TypeDecimal:
		return record.ParseDecimal(s)
	case TypeTimestamp:
		return record.ParseTimestamp(s)
	case TypeDate:
		return record.ParseDate(s)
	case TypeTime:
		return record.ParseTimeOfDay(s)
	default:
		return record.Value{}, fmt.Errorf("unknown column type %d", t)
	}
}

func (r *Reader) cell(bld *record.Builder, t ColumnType, cell string) error {
	switch t {
	case TypeString:
		bld.StringLiteral(cell)
		return nil
	case TypeInt:
		if cell == "" {
			bld.Null()
			return nil
		}
		n, err := strconv.ParseInt(cell, 10, 64)
		if err != nil {
			return record.ErrNotInt
		}
		bld.Int(n)
		return nil
	case TypeFloat:
		if cell == "" {
			bld.Null()
			return nil
		}
		f, err := strconv.ParseFloat(cell, 64)
		if err != nil {
			return record.ErrNotFloat
		}
		bld.Float(f)
		return nil
	case TypeDecimal, TypeTimestamp, TypeDate, TypeTime:
		if cell == "" {
			bld.Null()
			return nil
		}
		v, err := parseTyped(&r.scratch, t, cell)
		if err != nil {
			return err
		}
		bld.Value(v)
		return nil
	case TypeBool:
		switch cell {
		case "":
			bld.Null()
		case "true", "TRUE", "True", "1", "t", "T", "yes", "Y", "y":
			bld.Bool(true)
		case "false", "FALSE", "False", "0", "f", "F", "no", "N", "n":
			bld.Bool(false)
		default:
			return record.ErrNotBool
		}
		return nil
	default:
		return fmt.Errorf("unknown column type %d", t)
	}
}

// Close releases the reader; it does not close the underlying io.Reader.
func (r *Reader) Close() error {
	r.done = true
	return nil
}

// Header returns the column names once reading has started ("" before).
func (r *Reader) Header() []string { return r.header }
