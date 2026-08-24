package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseSize(t *testing.T) {
	cases := map[string]int64{
		"64MiB":    64 << 20,
		"1GiB":     1 << 30,
		"2KiB":     2 << 10,
		"100B":     100,
		"1.5\tGiB": (3 << 30) / 2,
		"5MB":      5_000_000,
		"123":      123,
	}
	for in, want := range cases {
		got, err := parseSize(in)
		if err != nil || got != want {
			t.Errorf("parseSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "MiB", "x1GiB"} {
		if _, err := parseSize(bad); err == nil {
			t.Errorf("parseSize(%q) should fail", bad)
		}
	}
}

func TestGeneratorDeterministicAndBounded(t *testing.T) {
	read := func() ([]byte, int64) {
		g := newGenerator("ndjson", 1<<20, 100)
		data, err := io.ReadAll(g)
		if err != nil {
			t.Fatal(err)
		}
		return data, g.records
	}
	a, na := read()
	b, nb := read()
	if string(a) != string(b) || na != nb {
		t.Fatal("generator is not deterministic")
	}
	if len(a) < 1<<20 || len(a) > (1<<20)+(70<<10) {
		t.Fatalf("generator size %d not near 1MiB limit", len(a))
	}
}

// genFmtRecord is the generator's original fmt implementation, kept as the
// oracle. The hand-rolled version exists so the harness does not charge the
// tokenizer for synthesising input; if the two ever diverge, every bench
// number since the change was measured on different data and is not
// comparable with what came before. That is what this test prevents.
func (g *generator) genFmtRecord(dst []byte, r uint64) []byte {
	id := g.records
	region := r % g.groups
	amount := float64(r%1_000_000) / 100.0
	active := r&1 == 0
	city := cities[r%uint64(len(cities))]
	if g.format == "csv" {
		return fmt.Appendf(dst, "%d,customer-%06d,user%d@example.com,%.2f,%t,g%05d,%s,%04d\n",
			id, id%1_000_000, id, amount, active, region, city, 3000+r%8000)
	}
	return fmt.Appendf(dst,
		`{"id":%d,"name":"customer-%06d","email":"user%d@example.com","amount":%.2f,"active":%t,"region":"g%05d","tags":["retail","au"],"address":{"street":"%d Collins St","city":"%s","postcode":"%04d"}}`+"\n",
		id, id%1_000_000, id, amount, active, region, id%400+1, city, 3000+r%8000)
}

func TestGeneratorMatchesFmt(t *testing.T) {
	// Group counts chosen to exercise both sides of the %05d pad width, and
	// record counts high enough to roll the %06d name field's padding.
	for _, groups := range []uint64{7, 100, 100_000, 2_000_000} {
		for _, format := range []string{"ndjson", "csv"} {
			g := newGenerator(format, 1<<30, groups)
			for i := range 20_000 {
				r := g.next()
				got := g.appendRecord(nil, r)
				want := g.genFmtRecord(nil, r)
				if !bytes.Equal(got, want) {
					t.Fatalf("%s groups=%d record %d:\n got %s\nwant %s", format, groups, i, got, want)
				}
				g.records++
			}
		}
	}
}

// TestProfilesAreWritten checks the -cpuprofile/-memprofile flags produce
// complete, readable profiles. A flag that silently writes nothing, or
// writes a file truncated because nothing closed it, costs whoever is
// chasing a regression an afternoon.
//
// The check is gzip plus a string-table probe rather than a real profile
// decode: the engine module is stdlib-only by doctrine (depguard enforces
// it) and there is no profile reader in the standard library. Gzip catches
// the truncation case on its own, since the CRC is in the trailer.
func TestProfilesAreWritten(t *testing.T) {
	dir := t.TempDir()
	cpuPath := filepath.Join(dir, "cpu.pprof")
	memPath := filepath.Join(dir, "mem.pprof")

	stop, err := startCPUProfile(cpuPath)
	if err != nil {
		t.Fatal(err)
	}
	r := runner{size: 32 << 20, watermark: 256 << 10, groups: 500, spillDir: dir}
	if _, err := r.run("transform"); err != nil {
		stop()
		t.Fatal(err)
	}
	stop()
	if err := writeHeapProfile(memPath); err != nil {
		t.Fatal(err)
	}

	// Sample-type names, present in the string table of every profile of
	// that kind whatever the sample count.
	cases := map[string]string{cpuPath: "nanoseconds", memPath: "alloc_space"}
	for path, want := range cases {
		body := gunzip(t, path)
		if !bytes.Contains(body, []byte(want)) {
			t.Errorf("%s: no %q in the string table, not a %s profile",
				filepath.Base(path), want, filepath.Base(path))
		}
	}

	// Empty paths must be inert, so the flags stay opt-in.
	noop, err := startCPUProfile("")
	if err != nil {
		t.Fatal(err)
	}
	noop()
	if err := writeHeapProfile(""); err != nil {
		t.Fatal(err)
	}
}

func gunzip(t *testing.T, path string) []byte {
	t.Helper()
	f, err := os.Open(path) //nolint:gosec // G304: path built from t.TempDir
	if err != nil {
		t.Fatalf("open %s: %v", filepath.Base(path), err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("%s is not a gzip profile: %v", filepath.Base(path), err)
	}
	body, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("%s is truncated: %v", filepath.Base(path), err)
	}
	return body
}

// burnSink keeps the busy loop below from being optimised away.
var burnSink int

// burnCPU spends roughly d of user CPU in this process.
func burnCPU(d time.Duration) {
	deadline := time.Now().Add(d)
	x := 1
	for time.Now().Before(deadline) {
		x = x*31 + 7
	}
	burnSink = x
}

// The CPU a run reports is the CPU that run spent. getrusage is cumulative for
// the process, so a run measured against a baseline of zero collects the
// binary's whole history: runtime init, flag parsing, input sizing, and any
// earlier run. Carrying a baseline forward fixes runs 2..n and leaves run 1
// wrong, which is the run a profiling invocation uses (-runs 1, no -warmup).
//
// The check is against a delta this test measures itself, not against a fixed
// number of milliseconds: the coverage pass instruments this binary, so a
// 1 MiB transform there costs orders of magnitude more than under a plain
// build and any absolute threshold is either flaky or vacuous. Bracketing the
// run with the same counter the run uses states the contract exactly. The
// burn beforehand is what makes a zero baseline visible, since without it the
// process's history might be small enough to slip under the slack.
func TestTheFirstRunReportsItsOwnCPUAndNotTheProcessHistory(t *testing.T) {
	const (
		burned = 400 * time.Millisecond
		// The only work between the test's readings and the run's own is a
		// couple of function calls.
		slack = 50 * time.Millisecond
	)
	r := runner{size: 1 << 20, watermark: 256 << 10, groups: 500, spillDir: t.TempDir()}

	burnCPU(burned)

	_, before, _ := procUsage()
	res, err := r.run("transform")
	if err != nil {
		t.Fatal(err)
	}
	_, after, _ := procUsage()

	reported, err := time.ParseDuration(res.userCPU)
	if err != nil {
		t.Fatalf("userCPU %q does not parse: %v", res.userCPU, err)
	}
	measured := after - before

	if reported > measured+slack {
		t.Errorf("run reported %s of user CPU; the process only spent %s across it. "+
			"%s was burned before the run, so the run is being billed history that is not its own",
			reported, measured, burned)
	}
	if reported+slack < measured {
		t.Errorf("run reported %s of user CPU but the process spent %s across it; the run is under-reporting",
			reported, measured)
	}
}

func TestScenariosSmoke(t *testing.T) {
	r := runner{size: 1 << 20, watermark: 256 << 10, groups: 5000, spillDir: t.TempDir()}
	for _, sc := range []string{"transform", "csv", "aggregate", "baseline"} {
		res, err := r.run(sc)
		if err != nil {
			t.Fatalf("%s: %v", sc, err)
		}
		if res.report.RecordsOut == 0 {
			t.Errorf("%s: no output records", sc)
		}
	}
	// aggregate at tiny watermark must have spilled
	rep, spilled, err := r.aggregate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if spilled == 0 {
		t.Error("aggregate at 256KiB watermark should spill")
	}
	// ~4.8k records over 5000 possible keys: expect most-but-not-all groups.
	if rep.RecordsOut < 2000 || rep.RecordsOut > 5000 {
		t.Errorf("aggregate groups out = %d, want 2000..5000", rep.RecordsOut)
	}
}
