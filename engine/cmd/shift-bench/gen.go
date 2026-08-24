package main

import (
	"io"
	"strconv"
)

// generator produces deterministic synthetic data as an io.Reader, so
// benchmarks measure the engine, not disk I/O, and runs are reproducible.
// A fixed-seed LCG drives field variation.
//
// The formatting is hand-rolled rather than `fmt.Appendf`. That is not
// micro-optimisation for its own sake: the generator runs lazily inside
// Read, which the source calls inside the read stage's TIMED region, so
// every cycle it burns is attributed to parsing. On the 1 GiB transform the
// fmt version cost 22% of the whole profile (`fmt.(*pp).doPrintf`, 2.95s of
// 17.44s) and inflated read-ndjson's share by roughly the same margin —
// the harness was charging the tokenizer for making up the data.
//
// The output is byte-identical to the fmt version; `TestGeneratorMatchesFmt`
// holds it there, so historical inputs are unchanged and only the
// measurement is corrected.
type generator struct {
	format    string // "ndjson" or "csv"
	limit     int64  // total bytes to emit
	emitted   int64
	records   int64
	groups    uint64
	buf       []byte
	off       int
	rng       uint64
	wroteHead bool
}

func newGenerator(format string, limit int64, groups uint64) *generator {
	return &generator{format: format, limit: limit, groups: groups, rng: 0x5DEECE66D}
}

func (g *generator) next() uint64 {
	g.rng = g.rng*6364136223846793005 + 1442695040888963407
	return g.rng
}

func (g *generator) Read(p []byte) (int, error) {
	if g.off >= len(g.buf) {
		if g.emitted >= g.limit {
			return 0, io.EOF
		}
		g.fill()
	}
	n := copy(p, g.buf[g.off:])
	g.off += n
	return n, nil
}

func (g *generator) fill() {
	g.buf = g.buf[:0]
	g.off = 0
	if g.format == "csv" && !g.wroteHead {
		g.buf = append(g.buf, "id,name,email,amount,active,region,city,postcode\n"...)
		g.wroteHead = true
	}
	// Emit ~64KiB per fill.
	for len(g.buf) < 64<<10 && g.emitted+int64(len(g.buf)) < g.limit {
		g.buf = g.appendRecord(g.buf, g.next())
		g.records++
	}
	g.emitted += int64(len(g.buf))
}

// appendRecord writes one record for the LCG draw r. It is the hand-rolled
// equivalent of the fmt format strings kept in genFmtRecord (test-only).
func (g *generator) appendRecord(dst []byte, r uint64) []byte {
	id := uint64(g.records) //nolint:gosec // G115: records only counts up, from zero
	region := r % g.groups
	cents := r % 1_000_000
	city := cities[r%uint64(len(cities))]
	postcode := 3000 + r%8000
	active := "false"
	if r&1 == 0 {
		active = "true"
	}

	if g.format == "csv" {
		dst = strconv.AppendUint(dst, id, 10)
		dst = append(dst, ",customer-"...)
		dst = appendPad(dst, id%1_000_000, 6)
		dst = append(dst, ",user"...)
		dst = strconv.AppendUint(dst, id, 10)
		dst = append(dst, "@example.com,"...)
		dst = appendCents(dst, cents)
		dst = append(dst, ',')
		dst = append(dst, active...)
		dst = append(dst, ",g"...)
		dst = appendPad(dst, region, 5)
		dst = append(dst, ',')
		dst = append(dst, city...)
		dst = append(dst, ',')
		dst = appendPad(dst, postcode, 4)
		return append(dst, '\n')
	}

	dst = append(dst, `{"id":`...)
	dst = strconv.AppendUint(dst, id, 10)
	dst = append(dst, `,"name":"customer-`...)
	dst = appendPad(dst, id%1_000_000, 6)
	dst = append(dst, `","email":"user`...)
	dst = strconv.AppendUint(dst, id, 10)
	dst = append(dst, `@example.com","amount":`...)
	dst = appendCents(dst, cents)
	dst = append(dst, `,"active":`...)
	dst = append(dst, active...)
	dst = append(dst, `,"region":"g`...)
	dst = appendPad(dst, region, 5)
	dst = append(dst, `","tags":["retail","au"],"address":{"street":"`...)
	dst = strconv.AppendUint(dst, id%400+1, 10)
	dst = append(dst, ` Collins St","city":"`...)
	dst = append(dst, city...)
	dst = append(dst, `","postcode":"`...)
	dst = appendPad(dst, postcode, 4)
	return append(dst, `"}}`+"\n"...)
}

// appendPad renders v in decimal, zero-padded to at least width digits —
// the `%0<width>d` verb.
func appendPad(dst []byte, v uint64, width int) []byte {
	var scratch [20]byte
	d := strconv.AppendUint(scratch[:0], v, 10)
	for i := len(d); i < width; i++ {
		dst = append(dst, '0')
	}
	return append(dst, d...)
}

// appendCents renders a cents count as fixed-point currency: 1234 -> 12.34.
// The fmt original computed float64(cents)/100 and printed it with %.2f,
// which round-trips exactly for cents below 2^53 — so this is the same
// string without the float.
func appendCents(dst []byte, cents uint64) []byte {
	dst = strconv.AppendUint(dst, cents/100, 10)
	dst = append(dst, '.')
	return appendPad(dst, cents%100, 2)
}

var cities = []string{"Melbourne", "Sydney", "Brisbane", "Perth", "Adelaide", "Hobart", "Darwin", "Canberra"}
