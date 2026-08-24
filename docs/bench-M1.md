# M1 Benchmark Results — Streaming Engine Exit Criteria

Run 2026-07-19 on Apple M4 Max (darwin/arm64), Go 1.26.2, single pipeline
(single core — parallelism arrives with the runner, ADR-0005). Reproduce
with `engine/cmd/shift-bench`; the generator is deterministic.

> **Read "Perf sprint baseline (2026-08-24)" at the end of this document
> before quoting anything above it.** Until that date the bench harness
> synthesised its input with `fmt.Appendf` inside the read stage's timed
> region, so every figure here bills the engine for 22% of the CPU and all
> of the allocations the harness spent making up data. The corrections all
> run in the engine's favour. The sections are kept as written because the
> ones marked "added 2026-08-04" reach conclusions about *shape* (RSS flat
> with input size, spill decided by operator not volume) that the correction
> does not touch.

## Exit criteria (ADR-0003) — all met

> Transform a 1 GB stream with peak RSS bounded by the watermark
> (~100 MB), zero disk writes below the watermark, honest metrics.

| Scenario (1 GiB input) | Peak RSS | Wall | Throughput | Spill |
|---|---|---|---|---|
| `transform` (NDJSON→flatten→filter→project→NDJSON) | **24.3 MiB** | 16.6 s | 62 MiB/s · 294k rec/s | 0 B |
| `csv` (typed CSV→filter→NDJSON, 13M records) | **13.5 MiB** | 22.0 s | 47 MiB/s · 591k rec/s | 0 B |
| `aggregate` (group-by, 1M groups, 64 MiB watermark) | **164 MiB**¹ | 16.4 s | 62 MiB/s · 298k rec/s | 337 MiB (single scratch file) |

¹ **This footnote was wrong and is corrected below** ("Small runners").
Aggregate RSS does not track the watermark and is *not* flat with
cardinality — it scales with distinct keys.

## Streaming vs naive buffered baseline (256 MiB input)

The baseline is the same workload implemented the way the incumbents' data
models behave: decode everything to `map[string]any`, transform, marshal.

**Both columns of this table include harness overhead** and understate the
engine. Quote the corrected figures in "Perf sprint baseline" instead: 131×
memory, 0.00 against 55.0 allocs/record. The 7.4 allocs/record below were
the bench generator's, not the engine's.

| | Streaming engine | Buffered baseline | Factor |
|---|---|---|---|
| Peak RSS | 22.9 MiB | **1.83 GiB** | **80× less memory** |
| Wall time | 2.55 s | 5.10 s | 2× faster |
| Heap allocated/record | 74 B | 1,743 B | 24× |
| Allocs/record | 7.4 | 62.4 | 8× |

Streaming RSS is **flat with input size** (22–24 MiB at 64 MiB, 256 MiB, and
1 GiB inputs); the baseline grows linearly at ~7× input size, which is the
scaling wall the platform exists to remove.

## 10 GiB — ETL-sized loads (added 2026-08-04)

Three points make a curve, not a law, so the exit-criteria run was repeated
at 10× the data to see whether "flat with input size" survives an order of
magnitude. Same machine, same binary, `-max-rss 100MiB` enforced:

| Scenario (10 GiB input) | Peak RSS | RSS @ 1 GiB | Wall | Throughput | Spill |
|---|---|---|---|---|---|
| `transform` (48.5M records) | **24.30 MiB** | 24.3 MiB | 63.9 s | 160 MiB/s · 758k rec/s | 0 B |
| `csv` (127.0M records) | **12.97 MiB** | 13.5 MiB | 88.3 s | 116 MiB/s · 1.44M rec/s | 0 B |

**RSS is identical at 10× the input** — 24.30 vs 24.3 MiB; the CSV case is
marginally *lower*. Zero spill in both. Memory is a function of the
watermark and batch sizing, not of how much data flows through, which is
the property that makes ETL-sized loads a scheduling question rather than a
sizing question.

Do **not** compare the throughput columns against the 1 GiB table above:
those were measured in a different session and the machine state differs
(see `docs/dev/04-runner.md` on between-session drift). RSS is the
comparable figure — it is set by configuration, not by CPU.

**Reading dominates.** The per-op breakdown says where the time goes:

| | `transform` | `csv` |
|---|---|---|
| read (parse) | 40.2 s (63%) | 68.8 s (78%) |
| all transforms | 19.4 s | 1.9 s |
| write | 4.3 s | 17.6 s |

Two thirds to three quarters of wall time is parsing input. Transform depth
is close to free by comparison — the same conclusion the trigger-path shape
sweep reaches from the other direction. For batch sizing, the source is the
constraint.

**Not yet proven at this scale:** multi-hour sustained runs, multi-TB
volumes, and real warehouse targets. And there is no checkpoint/resume
anywhere in the tree — a load that fails part-way restarts from zero, which
is the actual gap between "handles ETL volumes" and "is an ETL tool".

## Small runners: what actually bounds memory (added 2026-08-04)

Can a customer run on a 1 GiB box? For streaming flows, comfortably — and
for aggregates, the answer is set by **cardinality, not configuration**,
which is not what the M1 footnote claimed.

Squeezing the watermark 32× barely moves RSS (1 GiB input, 1M groups):

| Watermark | Peak RSS | Spill | Wall |
|---|---|---|---|
| 64 MiB | 177.4 MiB | 337 MiB | 7.27 s |
| 8 MiB | 163.2 MiB | 399 MiB | 7.10 s |
| 2 MiB | 153.2 MiB | 408 MiB | 7.05 s |

So ~150 MiB is not governor-tracked at all. Holding the watermark at 2 MiB
and varying distinct keys shows what it actually is:

| Groups | Peak RSS | Spill | Wall |
|---|---|---|---|
| 1,000,000 | 154.4 MiB | 408 MiB | 7.53 s |
| 100,000 | 33.0 MiB | 387 MiB | 6.58 s |
| 10,000 | 22.2 MiB | 112 MiB | 5.24 s |
| 1,000 | 17.7 MiB | 0 B | 4.78 s |

**Sizing rule: aggregate RSS ≈ 18 MiB + ~150 B per distinct key.**
(Superseded — see "Re-measured after ADR-0051" at the end of this document.)

Spilling *appears* close to free — the 2 MiB watermark spills 20% more than
64 MiB and runs marginally *faster*. **Do not generalise that.** These runs
are on an Apple M4 Max's local NVMe, and ~400 MiB of sequential writes on a
machine with plenty of free RAM is very likely absorbed by the page cache
and never fsynced before the process exits. The figure may be measuring
memory, not storage.

The trade is genuinely good where scratch is local NVMe. It is unproven on
throttled cloud block storage, a container overlay filesystem, or anything
network-attached — precisely the environments a memory-constrained runner
tends to live in. Re-measure with `-spill-dir` on the target volume before
sizing a small runner around spilling, and treat "spill instead of RAM" as
a hypothesis until then.

Streaming-only flows (filter/project/flatten/map) never touch the governor
and stay at ~24 MiB regardless of input size or runner size.

### Storage: what actually needs a fast disk

The intuitive split is "real-time needs no disk, batch needs NVMe". That is
the wrong axis, and following it would over-provision most deployments while
under-provisioning the one case that matters.

Two independent questions decide it.

**1. Does the flow spill at all?** Only *blocking* operators (aggregate,
join) hold state; streaming operators (filter, project, map, flatten,
coerce) hold none. A streaming-only flow writes **zero bytes of scratch at
any volume** — the 10 GiB transform above spilled 0 B, same as the 1 GiB
run. Volume is irrelevant; operator shape decides. A blocking operator whose
state fits under the watermark also never spills (1,000 groups: 0 B).

**2. If it spills, does the spill exceed free RAM?** The spill store
(`engine/spill`) writes through a 256 KiB `bufio.Writer` and **never
fsyncs** — deliberately, since durability is meaningless for scratch. The
file is also `os.Remove`d the instant it is created, so it exists only via
its fd. Spill that fits in free page cache may therefore never reach the
platter at all: the extent is released when the fd closes.

| Workload | Spills? | Storage needs |
|---|---|---|
| Any volume, streaming operators only | Never | Irrelevant — HDD is fine |
| Blocking operator, state under watermark | Never | Irrelevant |
| Blocking operator, spill fits free RAM | To page cache | Modest — HDD likely fine |
| Blocking operator, spill exceeds free RAM | To the device | NVMe/SSD earns its cost |

So the recommendation is per **flow shape**, not per workload type. A
real-time webhook flow doing high-cardinality dedup spills; a nightly
filter-and-load of 500 GB does not. Most integration work — map, filter,
route, load — never touches scratch at any size.

Note the interaction with chunked loads (ADR-0036): chunking reduces
per-task state, so it can move a job from the bottom row to the top one.
Splitting a load is a storage-sizing lever as well as a restartability one.

Only the last row is unverified — see the page-cache caveat above. Whether
it spills is measured directly (0 B vs 408 MiB); what spilling *costs* on
non-NVMe storage is not.

### The admission-accounting gap (risk, not yet fixed)

Admission (ADR-0005) charges every task `TaskWatermark + TaskOverhead`
(80 MiB by default) and the governor tracks only the watermarked portion. A
1M-group aggregate really costs ~154 MiB, of which the governor sees 2 MiB
at a 2 MiB watermark. **Admission therefore under-charges high-cardinality
aggregates**, and a small runner can admit several of them and exceed the
memory it was told to respect.

Practical guidance until accounting improves: on a memory-constrained
runner set `-mem-budget` to roughly half of physical RAM, and size
high-cardinality aggregate work against the rule above rather than against
the watermark. `max_concurrent_by_mem` in the capacity report is derived
from the 80 MiB figure and is optimistic for this shape.

## Micro-benchmarks (`go test -bench`)

| | Result |
|---|---|
| Record build (nested, 9 values) | 259 ns, **0 allocs** steady-state |
| Compiled path get (`$.addr.city`) | 42 ns, 0 allocs |
| NDJSON parse vs `encoding/json` | 1.8× faster, ~0 vs 44 allocs/record |

## Known follow-ups
- Float parsing allocates (`strconv.ParseFloat` needs a string); ~1 alloc/record on float-heavy schemas. Still true, and now the only allocation left on the `csv` path: exactly 1.00 alloc/record.
- ~~NDJSON read dominates pipeline cost (63%)~~ — the read *stage* is 54%, the tokenizer itself 44%. See "Perf sprint baseline". SIMD-style batching is still the next lever.
- Aggregate merge-phase memory should reserve against the governor with partition-size feedback. Add buffer pooling to that: 2.61 GiB of the aggregate's 6.05 GiB is unpooled `bufio` segment buffers.
- ~~Sum accumulates in float64~~ — done in ADR-0051; see below for the cost.

## Re-measured after ADR-0051 (2026-08-08)

Exact decimal/temporal kinds made `SUM` accumulate in 128 bits and `MIN`/`MAX`
keep the input's own kind and scale (closing issue #4). That state is wider than
three `float64`s, so the **aggregate** figures above were re-measured. Same
machine class, same deterministic generator.

The streaming numbers are unaffected and were not re-run in anger: `Value` did
not grow (the scale and zone offset ride in existing padding, asserted by
`TestValueStaysEightyEightBytes`), so nothing on the per-record path changed.
Spot check: `transform` at 64 MiB still peaks at **22.5 MiB**.

Cardinality sweep, 1 GiB input, 2 MiB watermark — directly comparable to the
table above:

| Groups | Peak RSS (was) | Spill (was) | Wall (was) |
|---|---|---|---|
| 1,000,000 | **202.0 MiB** (154.4) | 291.7 MiB (408) | 8.98 s (7.53) |
| 100,000 | **36.6 MiB** (33.0) | 279.4 MiB (387) | 7.49 s (6.58) |
| 10,000 | **22.3 MiB** (22.2) | 162.3 MiB (112) | 6.46 s (5.24) |
| 1,000 | **17.4 MiB** (17.7) | 0 B (0 B) | 4.86 s (4.78) |

**Revised sizing rule: aggregate RSS ≈ 17 MiB + ~195 B per distinct key**
(was ~150 B). The intercept is unchanged, which is the tell: the cost is
per-group accumulator state and nothing else. One `accum` went from 40 to 72
bytes — an `ExactSum` (24) plus the extreme's inline `record.ScalarBits` (16)
in place of three `float64`s.

Worth recording that the first implementation held the extreme as a full
`record.Value`, at 88 bytes rather than 16, and that measured **317.9 MiB** at
1M groups — a 1.9× regression rather than 1.3×. Nothing about the output
differed, which is exactly why it needed measuring rather than reasoning about:
`record.ScalarBits` exists because of this number.

The RSS gates in `make bench` are unaffected and still pass with headroom
(`aggregate` at 100k groups: 45.3 MiB against a 120 MiB ceiling).

Being explicit about the trade: high-cardinality aggregates now cost about 30%
more memory in exchange for sums that are correct. For a flow summing money that
is not a trade at all — the previous number was cheaper because it was wrong.
The sizing rule is what to plan against, and issue #3 (merge accounting) is
still the lever that would move the constant.

## Perf sprint baseline (2026-08-24)

Everything above this line was measured with a harness that charged the
engine for work the harness did. Read the correction first, then the table.

### The harness was in the measurement

`shift-bench` generates its input lazily inside `Read`, which the source
calls inside the read stage's timed region. The generator used
`fmt.Appendf`. So every cycle and every allocation it spent building a
record was billed to parsing.

The CPU profile of the 1 GiB `transform` put `fmt.(*pp).doPrintf` at 16.92%
and the whole generator at 22.25% of samples. The allocation side was worse:
the generator accounted for **all** of the 7.36 allocs/record the engine was
credited with.

The generator now formats by hand. Output is byte-identical, held there by
`TestGeneratorMatchesFmt` against the original `fmt` format strings as
oracle, so the workload has not changed and only the measurement moved.

| 1 GiB transform | fmt generator | hand-rolled | |
|---|---:|---:|---|
| Wall | 6.49 s | **5.37 s** | 17% of wall was the harness |
| Peak RSS (single run) | 24.3 MiB | **14.05 MiB** | 10 MiB was `fmt` buffers |
| Heap total | 320.4 MiB | **8.30 MiB** | |
| Allocs/record | 7.36 | **0.00** | all of it was the generator |
| read-ndjson stage share | 62.4% | **54.2%** | |

The corroboration is the `baseline` scenario, which shares the same
generator: its allocs/record went 62.4 to 55.0. Exactly 7.4, the same figure
the streaming side lost. Both sides of the 2026-07-19 streaming-vs-buffered
table were carrying the identical harness overhead.

So the zero-alloc steady state claimed in ADR-0003 and asserted by
`engine/stream/alloc_test.go` is real and the end-to-end harness was hiding
it. The engine allocates 8.3 MiB to run a 1 GiB transform, nearly all of it
arena growth in the first few batches.

Two headline figures elsewhere in this document are now understated in the
engine's favour and should be quoted from here instead:

- **Streaming vs buffered** (256 MiB, re-run today): 14.09 MiB against 1.85
  GiB is **131x** less memory, not 80x, and 0.00 against 55.0 allocs/record
  rather than 7.4 against 62.4. Wall is 1.47 s against 3.15 s, 2.1x, which
  is the one number that barely moved.
- **RSS flat with input size**: 14.05 MiB at 1 GiB and 14.12 MiB at 10 GiB.
  Still flat, and 10 MiB lower than the figure the earlier runs reported.

### The 63% tokenizer figure: confirmed as a stage, overstated as a tokenizer

The follow-up note above says "NDJSON read dominates pipeline cost (63%)".
That is right about the **stage** and wrong about the **tokenizer**, by
roughly 19 points.

1 GiB `transform`, CPU profile over three steady-state runs, 14.34 s of
samples:

| | cum | share |
|---|---:|---:|
| `ndjson.(*Reader).Next` (the whole read stage) | 7.56 s | 52.7% |
| ... of which `parser.parseLine`, the tokenizer proper | 6.29 s | **43.9%** |
| ... of which `generator.Read`, synthesising input | 0.73 s | 5.1% |
| ... of which scanner and reader machinery | 0.54 s | 3.7% |
| `Flatten` | 4.10 s | 28.6% |
| `ndjson.(*Writer).Write` | 1.01 s | 7.0% |
| `Project` | 0.99 s | 6.9% |

`parser.string` alone is 16.74% flat, the single largest leaf in the
profile. That is where A2's key interning and A3's structural scanning have
to land.

Take the generator out entirely and the tokenizer is 6.29 of 13.61 s of
engine CPU, **46%**. Both framings are honest; 44% is its share of the
process and 46% its share of the engine. Neither is 63%.

The share holds at scale: the 10 GiB run puts read-ndjson at 54.2% of stage
wall, the same as 1 GiB to one decimal place.

### Baseline table

Apple M4 Max, darwin/arm64, Go 1.26.6, single pipeline. Median of three runs
after one untimed warmup, except the aggregate rows, which are single runs so
their allocation profile lines up with the report.

| Scenario (1 GiB) | Wall | Throughput | Peak RSS | Allocs/rec | Heap total | Spill |
|---|---:|---:|---:|---:|---:|---:|
| `transform` (4.89M rec) | **5.37 s** | 190.5 MiB/s · 910k rec/s | 14.05 MiB | 0.00 | 8.30 MiB | 0 B |
| `csv` (13.00M rec) | **6.50 s** | 157.6 MiB/s · 1.98M rec/s | 15.81 MiB | 1.00 | 994 MiB | 0 B |
| `aggregate` (1M groups, 2 MiB wm) | **7.03 s** | 145.7 MiB/s · 695k rec/s | 203.3 MiB | 7.61 | 6.05 GiB | 292 MiB |
| `transform` (10 GiB, 48.5M rec) | 58.74 s | 174.3 MiB/s · 825k rec/s | 14.12 MiB | 0.00 | 8.30 MiB | 0 B |
| `baseline` buffered (256 MiB) | 3.15 s | 81.3 MiB/s · 391k rec/s | 1.85 GiB | 55.00 | 1.92 GiB | 0 B |

Per-stage share of the `transform` wall, which is the number A2 and A3 move:

| Stage | Seconds | Share |
|---|---:|---:|
| read-ndjson | 2.95 | 54.2% |
| flatten | 1.54 | 28.2% |
| project | 0.44 | 8.1% |
| write-ndjson | 0.44 | 8.1% |
| active-only (filter) | 0.07 | 1.3% |

Aggregate cardinality sweep, 1 GiB input at a 2 MiB watermark, directly
comparable to the ADR-0051 table above:

| Groups | Peak RSS (was) | Spill (was) | Wall (was) | Allocs/rec |
|---|---:|---:|---:|---:|
| 1,000,000 | **203.3 MiB** (202.0) | 291.7 MiB (291.7) | 7.03 s (8.98) | 7.61 |
| 100,000 | **39.2 MiB** (36.6) | 279.4 MiB (279.4) | 6.40 s (7.49) | 6.83 |
| 10,000 | **23.0 MiB** (22.3) | 162.3 MiB (162.3) | 6.74 s (6.46) | 3.94 |
| 1,000 | **11.3 MiB** (17.4) | 0 B (0 B) | 3.75 s (4.86) | 0.00 |

Spill bytes are byte-for-byte identical to the previous run, which is the
check that the generator rewrite left the data alone. RSS is flat or a
little higher at the top three rows and 6 MiB lower at 1,000 groups, where
nothing spills and the only thing that changed is the harness.

The sizing rule survives with a smaller intercept: **aggregate RSS is about
11 MiB, plus another 11 MiB once spilling engages, plus ~182 B per distinct
key.**

### What the profiles say about A2, A3 and A4

Three things worth knowing before the work starts.

**A2 and A3's targets need restating.** They were written against 10.5 s of
read-ndjson in a 16.6 s transform. Read-ndjson is 2.95 s in a 5.37 s
transform today, and about 0.5 s of the old figure was the generator. The
absolute-seconds targets in `.plans/02-stream-a-performance.md` are already
met by a factor of three and mean nothing now. Judge A2 and A3 on the share
(44% tokenizer, 54% stage) and on `BenchmarkParse`, not on the old seconds.

**Flatten is the second lever and nobody has named it.** 28.2% of the
transform, `Flatten.func2` at 6.00% flat, and it runs on every record before
the filter drops half of them. It costs more than the writer, the projection
and the filter combined. There is no issue for it.

**Aggregate's cost is the spill path, not the accumulator.** At 1,000 groups
the aggregate allocates nothing and peaks at 11.3 MiB. Turn spilling on and
the allocation profile at 1M groups is:

| | alloc_space | share |
|---|---:|---:|
| `bufio.NewWriterSize` via `spill.Store.StartSegment` | 1.29 GiB | 21.3% |
| `bufio.NewReaderSize` during merge | 1.32 GiB | 21.8% |
| `aggSource.observe` | 1.86 GiB flat | 30.8% |
| `aggSource.mergePartition` | 1.21 GiB flat | 20.0% |

A fresh 256 KiB buffer pair per spill segment, never pooled, is 2.61 GiB of
the 6.05 GiB total. The CPU profile agrees about where the time goes:
`syscall.rawsyscalln` is 35.95% flat, the largest leaf in the whole
aggregate profile. Issue #3 is about merge-phase *reservation*, and it is
correct, but pooling the segment buffers is a smaller change against a
bigger number and it should land in the same pass.

Profiles are archived in `docs/bench-profiles/2026-08-24-perf-baseline/`
with the exact commands that produced them.
