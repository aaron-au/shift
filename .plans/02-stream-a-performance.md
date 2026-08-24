# Stream A: performance engine

Branch: `perf/ndjson-and-aggregate` off main after Phase 0. Engine-only, near-zero conflict with streams B and C. This stream carries the product thesis: fastest iPaaS, extreme concurrency, bounded only by cores and the governor.

Constraints that bind every item here:

- Engine is stdlib-only (depguard enforces it).
- Zero-alloc steady state on the hot path; `alloc_test.go` bounds are contracts, not suggestions.
- The ndjson tokenizer is differential-tested against `encoding/json`; that suite must stay green through any rewrite.
- Honest metrics: real pprof CPU and alloc profiles, never wall-clock-as-CPU, never global MemStats deltas.
- Batch lifetime rules (batchtest) and payload-free errors (payloadtest) apply to everything touched.

## A1: baseline and bench harness [S] [CORE]

Depends on: nothing. Do first, everything else measures against it.
Refs: `docs/bench-M1.md` (read-ndjson 10.5s of a 16.6s 1 GiB transform, 63% of pipeline cost), `docs/test-plan.md` backlog, `engine/cmd/shift-bench`.

Work: re-run shift-bench on post-Phase-0 main with CPU and alloc profiles. Record the tokenizer's exact share; the 63% figure is from M1, confirm or correct it. Extend per-connector throughput benchmarks where `runner/internal/api/throughput_bench_test.go` leaves gaps.

Exit: baseline table committed (bench doc section), profiles archived, A2/A3/A4 have honest before numbers.

## A2: ndjson slice 1, batch tokenization + key interning [M] [CORE]

Depends on: A1.
Refs: issue #1. Levers named there: batch tokenization, per-batch key interning (SWAR is slice 2, A3).
Files: `engine/format/ndjson/` (reader, value parser), tests: `ndjson_test.go`, `alloc_test.go`, `fuzz_test.go`, `exact_test.go`, `lifetime_test.go`.

Also owned here: the ndjson half of TC-022 residual. Width is currently bounded only indirectly by the per-line cap, the "property holds by accident" shape. Add an explicit width bound while in these files, plus a bomb test, and update the register row. Stream C explicitly excludes ndjson so this cannot land twice.

Exit, numeric: read-ndjson wall on the 1 GiB transform 10.5s to 7.5s or better (share 63% to 50% or under). Differential, fuzz, alloc, batchtest suites green. Allocs per record not regressed. Register updated for the ndjson width bound.

## A3: ndjson slice 2, SWAR/branchless structural scanning [L] [STRETCH]

Depends on: A2 merged, A4 merged. This item is sprint-sized by itself; do not start it while core items are open.
Refs: issue #1, target 2-3x parse throughput.

Exit, numeric: 1 GiB transform total 16.6s to 11s or better, tokenizer share 40% or under, all A2 guards still green.

## A4: governor-accounted aggregate merge [M] [CORE]

Depends on: A1. Runs parallel with A2 (different files).
Refs: issue #3. Merge phase reserves unconditionally per partition; a skewed partition reaches ~2.5x watermark RSS at 1M groups. Issue names the fix: partition-size feedback (split oversized partitions on spill) and reserve-with-spill during merge.
Files: `engine/stream/aggregate.go`, `engine/mem/governor.go`, `engine/spill/store.go`, tests `aggregate_test.go`, `aggregate_exact_test.go`.

Exit: skewed 1M-group bench peak RSS bounded at watermark plus the fixed intercept (~17 MiB) plus one-batch slack, not ~2.5x watermark. Bench table row added. Register row appended for the new invariant ("merge-phase memory is governor-accounted") with a skew fixture that fails without the fix.

## A5: concat ready-input-first multiplex [M] [STRETCH]

Depends on: nothing (independent; second agent can take it).
Refs: `docs/dev/02-engine.md:248`, ADR-0029 open questions. Correctness does not need this; latency under mixed-speed inputs does.
Files: `engine/stream/merge.go`, `merge_test.go`, leak tests.

Design note: concat today is single-goroutine, zero-queue, one-batch memory. Ready-first needs a goroutine per input feeding a bounded hand-off. It must preserve pull-model backpressure, the one-batch-per-input memory bound, and pass leaktest.

Exit: a slow-input/fast-input fixture shows the fast input progressing (head-of-line blocking gone). Memory bound asserted. ADR-0029's open question annotated as resolved in the ADR itself; no superseding ADR needed since the question was explicitly left open.

## A6: starlark per-script memory ceiling, interim [S-M] [STRETCH]

Depends on: nothing.
Refs: HANDOVER.md item 5. Measured: `{"x": "a" * 200000000}` completed inside a 1000-step fuel budget having allocated 190 MiB. The full fix is wazero and out of sprint scope.
Files: `runner/internal/starlarkop/` (isolate, value adaptation), tests `security_test.go`, `isolate_test.go`.

Scope, deliberately bounded: cap materialised value and string sizes in the adaptation layer, or a conservative allocation budget hooked where values are built. Record the residual risk and the wazero decision as an ADR note (ADR-0052).

Exit: the 200 MB string case is refused with a redacted, payload-free error before the large allocation happens. Register row appended.

## Within-stream order

A1, then A2 and A4 in parallel, then A3. A5 and A6 any time, ideally a second agent.
