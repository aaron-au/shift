# 02 — The Streaming Engine (`engine/`)

The engine is the product's core thesis made code: transformations that are
memory-bounded regardless of payload size, disk-touching only above an
explicit watermark, with honest metrics. It is **stdlib-only** — adding a
dependency to `engine` requires an ADR.

## The record model (`engine/record`)

A `record.Value` is one node of a hierarchical, typed tree:

- Scalars: null, bool, int64, float64, string, bytes. Stored inline in an
  88-byte struct; string/bytes payloads are **views into a batch arena**.
- Exact scalars (ADR-0051): decimal, timestamp, date, time. Also inline, and
  they cost **no extra memory**: `kind` is a `uint8` followed by alignment
  padding, so a second `int8` (`aux`) fits for free — it carries a decimal's
  scale and a timestamp's zone offset. `TestValueStaysEightyEightBytes`
  asserts the struct has not grown.
- Containers: list and map. Children live in contiguous slices handed out
  by the batch's slab allocators; maps keep parallel key slices and
  **preserve field order**. Field lookup is a linear scan (records are
  narrow; it benchmarks faster than map overhead at typical widths).

A decimal is exactly `coefficient × 10^-scale`, which is why a `NUMERIC(12,2)`
or a CSV money column survives a round trip that `float64` would round.
`record.Compare` orders `int` and `decimal` **without float64 in the path** (128
bits where a rescale would overflow), so no comparison result depends on binary
rounding; a comparison involving `float` is documented as inexact. Two numeric
towers therefore coexist — exact (`int`, `decimal`) and inexact (`float`) —
and mixing them is legal and lossy.

JSON keeps its existing behaviour: a bare `10.10` in NDJSON stays a float. Only
a **declared** type produces a decimal (a CSV/fixed-width column type, a
database `NUMERIC`, or an explicit `coerce`), because silently promoting every
fractional JSON number would change the output of every existing flow.

There is deliberately **no `map[string]interface{}` anywhere** — that
pattern is what makes the incumbents (and our own v0 prototype) slow.

### Batches and the lifetime contract

`record.Batch` owns three chunk allocators (byte arena, `[]Value` slab,
key slab). Chunks never grow in place, so views stay valid until `Reset()`;
`Reset` keeps the largest chunk of each allocator, which is why a warmed
batch reaches **zero steady-state allocations** (259 ns to build a nested
record, 0 allocs — `record` benchmarks).

**THE contract** (violating it is the classic engine bug):

> A batch returned by `Source.Next` is valid only until the next
> `Next`/`Close` call. Sources reuse batches. Anything that retains data
> across batches must deep-copy via `record.CopyValue(dstBatch, v)`.

The contract is enforced, not trusted. `record.(*Batch).Poison()` is the
primitive: it scribbles over the arena **and** releases it, because reuse alone
would let a stale view keep reading plausible bytes. `engine/batchtest` wraps a
source with it (`AssertPoisonSafe`, `AssertPoisonSafeChain`) and destroys each
batch the instant its lifetime ends, so a reader or operator that retained a
slice fails its own existing assertions rather than needing a new test
(TC-009). `engine/leaktest` covers the other half for anything that starts
goroutines: `TestMain(m) { leaktest.Main(m) }` fails a package that leaves one
running, by identity diff rather than a denylist (TC-001). Both are stdlib-only
— `engine/go.mod` has no dependencies and that is the point, which is also why
the gateway keeps a verbatim copy of `leaktest`.

Construction goes through `batch.Builder()` — a stack machine
(`BeginMap`/`Key`/`Int`/.../`EndMap`, then `Finish()`). On container close
the children are copied from scratch into exact-size slab slices. The
builder panics on malformed sequences (value without key, mismatched ends)
— these are programmer errors, not data errors.

### Paths

`record.ParsePath("$.addr.city")` compiles once at pipeline build time into
steps; evaluation is ~42 ns with zero allocations. **Never** resolve string
paths per record.

## Pipelines (`engine/stream`)

Pull-based: a `Source` produces batches; operators wrap the upstream source
and transform batches **in place** (they may rebuild records using the
flowing batch's own builder — everything shares that batch's allocators);
a `Sink` consumes. One batch is in flight per pipeline, so memory ≈ batch
size + explicit operator state.

- `Project(fields...)` — rebuild records as flat maps of compiled-path
  values (referenced, not copied).
- `Filter(name, pred)` — compacts the record slice in place; fully-filtered
  batches are skipped without surfacing downstream.
- `Coerce(rules...)` — in-place top-level type conversion (uses
  `Value.SetIndex`, which works because child slabs are shared).
- `Flatten(sep)` — nested maps to dotted top-level keys; single shared key
  buffer, zero steady-state allocs.
- `Map(fields)` — the declarative mapper (ADR-0027): each `MapField` names an
  output path and one source (a compiled input path, a constant, or a concat
  expression), with optional default and target kind. Nested output paths build
  nested maps, so a whole record shape is a data structure rather than code.
- `Tap()` — passes every batch through untouched. It is the only operator whose
  purpose is to do nothing: the pipeline stamps each operator with its step id
  and the sampler keys on that, so an identity operator is what makes "sample
  here" nameable (ADR-0048 §5, `@probe`). Finding it in a profile costs one
  batch hand-off, not a missing transform.
- `Aggregate(spec)` — the blocking, spillable group-by (below).

All of them are built on `Apply(name, fn)`, which appends one named
`Transform` (batch in, batch out, in-place mutation allowed). Use it directly
when a transform has no convenience method of its own.

Every operator gets an `OpStats` (batches, records in/out, nanoseconds of
its own work only) named after its kind; `RenameLastOp` stamps the flow step
id over that name, so telemetry and any `OpError` both carry the step id.
`Pipeline.Run` returns the report; the runner persists it per task. Metrics
are honest or absent — never wall-clock-as-CPU (a v0 sin).

## Memory governance and spill (`engine/mem`, `engine/spill`)

`mem.Governor` is watermark accounting: `TryReserve(n)` fails when the
budget would be exceeded — **a failed reservation is the spill signal**,
not an error. `Reserve` (unconditional) exists so accounting stays honest
when an allocation already happened.

`spill.Store` is the only sanctioned disk-touch: one `os.CreateTemp`'d file,
**unlinked immediately** (survives until close, vanishes on any process
death), append-only segments, `io.SectionReader` reads. Never a directory
of small files. `spill.Encoder/Decoder` is the compact binary codec for
values — also reused as the connector wire framing (ADR-0007).

That reuse has a consequence worth stating where the codec is described: the
spill file never outlives its process, but a **frame does cross to another
process**, and a signed connector version stays runnable for as long as a flow
pins it (ADR-0047). So codec tags are **append-only** — existing numbers and
payloads are never changed — and new kinds are gated by the negotiated
`sdk.ProtocolVersion` (2 since ADR-0051). Pushing to a connector that
negotiated 1 uses `spill.NewEncoderProtocol1`, which refuses the exact kinds
with an actionable message instead of letting the subprocess fail on an unknown
tag.

### The spillable aggregate, concretely

1. Group keys are encoded to bytes (the binary codec) and hash-partitioned
   (default 8 partitions, `maphash` seed per run).
2. Each new group `TryReserve`s its estimated cost. On failure: **all**
   partitions serialize their partial accumulators to one segment each,
   maps are cleared, memory released, and accumulation continues.
3. At emit time, partitions merge one at a time (in-memory state + their
   segments), bounding merge memory to the largest partition, and emit as
   normal batches.
4. Spilled vs unspilled results are byte-identical (tested), including the
   scale of a decimal and the zone offset of a timestamp — asserted on the
   canonical text, because a dropped scale still compares numerically equal.

Accumulators: count (`int64`), sum, and one running extreme for MIN/MAX.

`SUM` accumulates **exactly** in 128 bits for `int` and `decimal` inputs
(ADR-0051 §3, closing issue #4 — the old `float64` accumulator could not
represent `2^53+1`), and in `float64` only from the moment a `float` appears in
the column. So an int column sums to an `int`, a decimal column to a `decimal`
at the finest scale any input used, and a mixed column to a `float`. A total
that cannot be represented is an **error**, not a wrap and not a saturated
value: both of those are indistinguishable from a correct total downstream. The
exact accumulator is only consulted for an `AggSum`, so `MIN` over values too
large to add still works.

MIN/MAX keep the extreme as `record.ScalarBits` — a scalar's inline payload, 16
bytes rather than a `Value`'s 88 — so an extreme comes out with the kind and
scale of the input it came from rather than widened to a float. The compact form
is not a micro-optimisation: one `Value` per group per agg measured 317.9 MiB at
a million groups against 202.0 MiB for the bits (docs/bench-M1.md). Holding it
across batches is safe **only** because a numeric scalar has no arena or slab
pointers; `observe` rejects every non-numeric kind before it can reach there,
and the spill reader re-checks, so a corrupt segment cannot leave an extreme
pointing into a recycled arena.

## Multi-path execution — fan-out and fan-in (ADR-0029)

Everything above describes one pull chain. Flow model v3 makes the data path
a DAG, and the pull model is preserved *within* each linear segment — a
maximal one-in/one-out run of operators is exactly the fused `Pipeline`
above. The new machinery lives only at the seams between segments.

### Fan-out: `engine/stream/fanout.go`

One goroutine drives the upstream segment (a single producer — the source is
never pulled twice), and each branch runs as its own consumer goroutine
reading a **bounded queue** of batches.

The hard part is the batch-lifetime contract: a batch is valid only until the
next `Next`. Handing the same batch to two branches that pull at different
rates violates it immediately. The resolution is ownership, not aliasing:

- A branch marked `Shared` reads the snapshot with **no copy**, under a
  refcount; the arena returns to the pool when the last branch releases it.
  The caller sets `Shared` only where the branch provably never mutates — a
  tee straight to a sink, or a router branch that already owns its batch
  exclusively.
- Every other branch **copy-on-writes**: it copies the snapshot into its own
  batch and releases the shared one, so its operators may mutate freely.
  `Shared` is opt-in and `false` (⇒ COW) is always the safe default.

A `router` never copies at all — each record goes to exactly one branch, so
it *partitions* the input batch into per-branch batches (moves, not copies).

**Backpressure** is the bounded queues themselves. When a branch's queue is
full the driver blocks on that branch; it never skips ahead and never grows
the queue. The tee therefore runs at the pace of its slowest branch, and at
most `depth × branches` batches are ever in flight. Spill under sustained
backpressure (ADR-0029 §2) is deliberately **not** built: blocking is already
memory-bounded and correct, so spill would only decouple a slow branch — an
optimization, not a correctness fix.

A branch error becomes an `OpError` tagged with the branch's step id, cancels
the shared context, and tears down its siblings. There is no `Close` on the
node — the join is `fanoutExec.finish`, which closes the queues (branches drain
then see EOF), `wg.Wait()`s every branch goroutine, cancels, drains whatever
was left queued, and closes the upstream. Nothing returns until that has
happened, so no goroutine outlives the task.

### What an engine error may say

**An error names the field, the row, the column and the wanted KIND. It never
quotes the value.** The vocabulary is seven sentinels in
`engine/record/parseerr.go` (`ErrNotInt`, `ErrNotDecimal`, `ErrNotTimestamp`,
…), matchable with `errors.Is`.

This is a hub-blindness rule, not a style rule. An engine error is wrapped by
the pipeline, reported by the runner and written by the hub to `tasks.error`,
where it outlives the run — so a quoted cell is payload at rest in the control
plane, which ADR-0016 forbids. Every step in that chain is individually
correct, which is why the leak survived until TC-036 looked at the composition.
The value an author needs is in test-mode capture (ADR-0014): runner-only,
bounded, redacted, ephemeral.

Two consequences worth knowing before writing a new reader: sentinels also make
the failure reason machine-readable (ADR-0053's `@verify` reports a rule, not a
sentence), and they allocate nothing, so rejecting a column of a million bad
cells costs nothing. `engine/payloadtest` is the gate.

### Fan-in: `engine/stream/merge.go`, `join.go`

- **`concat`** — strict round-robin: one batch per input per turn, skipping
  inputs that have reached EOF. It is single-goroutine and has no queues at
  all. Each `Next` pulls exactly one input and forwards its batch, so
  backpressure is the pull model itself, memory stays at one batch, and
  records are **moved** rather than copied. Order across inputs is interleaved
  and unspecified. The price is head-of-line blocking: a slow input stalls the
  merge for the turn it owns. A ready-input-first multiplex would remove that
  and is listed in ADR-0029's open questions — correctness does not need it, so
  it is not built.
- **`join`** — a keyed equi-join, and the engine's second blocking operator.
  It reuses the aggregate's spill machinery exactly: the **build** (right)
  input is consumed fully into a hash table keyed by the encoded join value,
  each row `TryReserve`ing its cost and the table **grace-hash spilling
  partitions** on watermark. Build rows are `record.CopyValue`'d in — they
  must outlive their source batch.

  There are **two probe paths**, and which one runs decides what the join
  costs. While the build table fits under the watermark, `fastNext` streams the
  **probe** (left) input one batch at a time and looks each record up in place:
  zero-copy, memory ≈ one batch, one pass over the probe.

  Once the build has spilled, the probe stops streaming. `spillProbe` drains
  the **entire** probe input into one scratch segment first, and `graceNext`
  then loads one build partition at a time and **re-scans that whole segment
  for each partition**, keeping only the records that hash to it (probe records
  come from a reused decode batch, so grace-mode output rows are copied).
  Memory is still bounded by the largest single partition rather than total
  cardinality — that part of the claim holds. The I/O is not one pass: it is
  one full write of the probe plus `Partitions` full reads of it, 8 by default.
  Size a spilling join against that, and lower `Partitions` to trade probe
  re-reads for a larger resident partition.

  Blocking on the build side only means the common enrichment shape — large
  left, small right — stays memory-bounded by the right input's table, and
  keeps the fast path.

### The seam between stages: `pipe.go`, `spillbuffer.go`

`RunTee`/`RunRouter` are drivers: they own the upstream pull loop and each
branch has to terminate at a `Sink`. That is exactly right when a fan-out feeds
N sinks, and useless when a branch feeds a merge, which needs a `Source`.

`stream.NewPipe(depth)` closes that gap and is the seam the runner actually
puts between DAG stages. It is a bounded queue exposing a `Sink()` and a
`Source()`, so two stages run concurrently and press back on each other rather
than buffering a stream. Two rules it exists to honour: a batch handed to
`Write` is copied before queueing (batch lifetime — the same copy a
copy-on-write fan-out branch already pays), and closing the `Source` releases
any writer blocked on a full queue with `ErrPipeClosed`, so a failed downstream
tears the producing stage down instead of hanging it. Errors do **not** travel
through a pipe: the driver that ran a stage reports its failure, and the reader
just sees the stream end. Giving the pipe two jobs would make error ordering
racy.

`stream.NewSpillBuffer(store, gov)` is the same seam for the one shape where
backpressure is the bug (TC-029). In `src → tee → [probe, build] → join`, the
join will not read the probe branch until the build branch has ended, so a
bounded pipe on the probe side fills, the tee blocks, and the build side it
also feeds never gets another record. Nothing times out and the task holds its
admission reservation forever. There is no rate at which a producer can feed a
consumer that is not reading, so this buffer's writer never blocks — records
stay in memory while `mem.Governor` grants them, and the first refusal switches
it to the scratch store permanently. That "permanently" is what keeps arrival
order: memory always holds the earliest records, so draining memory then spill
needs no merge.

### One error out of many (`outcome.go`, ADR-0031)

A fan-out cancels its shared context the moment any branch fails, so the
innocent siblings and the driver all return `context.Canceled`. Reporting those
buries the cause; reporting whichever error arrived first is a race between
goroutines. `stream.Canonical(parent, errs...)` resolves the one error worth
reporting, in order: a deliberate stop wins and is **not** a failure; otherwise
the first non-cancellation error in the caller's order (the fan-out executor
passes branches in declaration order, so it is deterministic); otherwise a
cancellation only when the **parent** context is done, meaning the caller
really did abort; otherwise any remaining error, because silently dropping one
is the thing ADR-0005 forbids.

`stream.ErrStopRequested` is the `@stop` terminal's sentinel and `IsStop`
matches it. It must not be modelled as a failure: with retry on, the hub would
re-dispatch a flow the author deliberately ended, and with a default
dead-letter handler, a clean exit would page someone. `stream.Classify` returns
the whole `Outcome` — canonical error, `Stopped`, and the id of the step that
stopped, recovered from the `OpError` tag rather than by parsing a string — so
a caller cannot report a stop as an error by checking only one half.

The runner compiles a v3 `Plan` onto these primitives in
`runner/internal/service/service_multipath.go`, which dispatches to the general
compiler in `runner/internal/service/dag.go`. That compiler walks the whole
adjacency, so **any validated topology runs** — nested fan-outs and mixed
fan-out/fan-in included. See §"Flow documents" in
[04-runner.md](04-runner.md) for how a v3 plan maps onto them.

## Formats (`engine/format/...`)

- `ndjson`: hand-rolled within-line recursive-descent parser building
  directly into batch arenas. Unescaped strings copy exactly once
  (input → arena). Differential- **and fuzz-tested against
  `encoding/json`** — both parsers must agree on accept/reject and value;
  run the fuzzer when touching it (`go test -fuzz=FuzzDifferential`).
  Strictness notes: JSON number grammar enforced (stdlib's `ParseFloat`
  alone would accept `01`, `1.`); raw invalid UTF-8 passes through on read
  and is sanitized on write (documented divergence). **Reading is unchanged by
  ADR-0051** — a bare `10.10` is still a float — because promoting every
  fractional JSON number would move the output of every existing flow. Writing
  a decimal emits a bare JSON number with the exact digits (quoting it would
  change the field's JSON *type* and break schema-validating consumers);
  temporal values write as RFC 3339 / ISO 8601 strings, JSON having no
  temporal type.

  `ndjson.NewJSONReader` is the second reader in the package and reuses the
  same value parser. It reads through an `encoding/json.Decoder`, so it handles
  a standard JSON **array**, a single object or scalar, and a stream of
  concatenated values — including pretty-printed input, where the line-based
  `Reader` cannot help. Only one element's raw bytes plus the current batch are
  resident; the document is never materialised. The http connector picks
  between the two on the response `Content-Type`, which is what makes an
  ordinary JSON API a streaming source. One bound to know about: `Decode`
  materialises a whole value, so a `valueBudget` caps a single top-level value
  at `MaxLineBytes`. Nothing bounded it before that, and a gzipped 521,845-byte
  response with no newlines in it measured 2,561 MiB of heap (TC-019).
- `csvf`: `encoding/csv` in `ReuseRecord` mode + per-column type hints
  (int/float/bool/decimal/timestamp/date/time; empty typed cells → null; cells
  are trimmed before typed parsing, since CSV exported from a fixed-width
  system carries padding). `TypeDecimal` is what makes a money column
  round-trip: read and written back, `10.10` is still `10.10`, where a float
  column returns `10.1` (both directions are asserted in
  `TestAMoneyColumnRoundTripsExactly`).
- `xmlf`: streaming reader over `encoding/xml`'s token stream (at most one
  record's subtree resident), plus a writer that is its **exact inverse** —
  attributes back to attributes, `#text` back to character data, a list back
  to the repeated element that produced it, so a document round-trips.
  Namespace prefixes deliberately do NOT survive: the reader strips them, so
  inventing one on the way out would be a guess.
- `fixedw`: column-positional fixed width — the last of ADR-0004's
  first-class workloads, and the only format here that is **not
  self-describing**, so the layout is configuration rather than a default (a
  `fixedw` node with no `columns` is refused, not defaulted). Columns are
  contiguous and a gap is an unnamed **filler**, exactly as the copybooks that
  produce these files express it — there are deliberately no start offsets to
  drift out of sync after an edit. This is where ADR-0051 pays: `zoned`
  overpunch decimals (`0001010{` is +10100, `0001010}` is negative — the sign
  lives in the last byte) and implied decimal places (`Scale`) are the format's
  native vocabulary, and reading them as `float64` would reintroduce rounding
  at the very first step.

  Everything positional fails silently when it is wrong, so this package
  **refuses rather than guesses**: a short record is an error, unexpected
  trailing content is an error, and a value too wide for its column is an error
  rather than a trim — a silently truncated account number is indistinguishable
  from a real one downstream. The same principle covers precision: writing
  10.105 into a 2-decimal column is refused, while 10.1000 (trailing zeros
  only) rescales silently. The default trim is chosen by pad character, because
  stripping a zero pad from both ends would read "000100" as 1.
- `edi`: X12 and EDIFACT, one record per **segment**
  (`{tag, elements:[[components]]}`). Structure, not semantics — no envelope
  grouping, no transaction-set validation. Delimiters are discovered from the
  interchange (X12's fixed-width ISA header, EDIFACT's optional UNA), never
  configured, because a configured separator disagrees with the file the moment
  a partner changes theirs. Every element is always a list of components, so a
  composite arriving where a partner previously sent a scalar does not change
  the shape downstream. Read-only.
- Writers stream; the NDJSON writer has an escape fast path and matches
  encoding/json's float formatting choices.

**Reaching a flow.** A format in `engine/format` is invisible until a connector
offers it. `connectors/internal/fileformat` is the single registry the
file-shaped connectors (fs, sftp, ftp, s3, azureblob) delegate to for the
enum, validation, and reader/writer construction — so adding a format is one
edit rather than one per connector, and an unknown format is an error rather
than a silent fall-through to NDJSON. `xmlf` shipped without that wiring and
was unusable from any node until it was added.

## Schema validation (`engine/schema`)

A closed JSON Schema subset, compiled once and evaluated per value. It exists
instead of a dependency because JSON Schema's own rule is that an unrecognised
keyword is an *annotation* and passes silently — which makes a typo a schema
that validates nothing, forever, with no error anywhere. Here an unknown
keyword is a compile error, and `format` **asserts** rather than annotates.

### Temporal kinds are string kinds to a schema

The package began as the validator for control-plane documents, which arrive as
JSON and therefore only ever hold the JSON kinds. ADR-0053 put it on the DATA
path: a `verify` router compiles a schema once and evaluates it against every
record flowing through the step (`runner/internal/service/verify.go`). Records
do not come only from JSON — a CSV or fixed-width source with a
timestamp/date/time column emits `KindTimestamp`/`KindDate`/`KindTime`
natively.

The invariant, and the one worth holding onto:

> **A record gets the same verdict as its own JSON rendering.**

The schema author wrote the schema against the shape they saw on the wire, and
JSON has no temporal type, so the writer emits RFC 3339 / ISO 8601 **strings**.
Before this was fixed, the type gate had no arm for the temporal kinds and they
fell to `default: return false` — so a fixed-width feed with a date column sent
**100% of its records to the verify step's invalid arm**, while the identical
data routed through NDJSON passed. Nothing in the data or the schema would have
explained it.

So `typeSet.matches` accepts them as strings, and `evalTemporal` asserts the
string keywords against `AppendText`'s canonical rendering — the same rendering
the format writers emit. Accepting the kind but skipping `format` and `pattern`
would have been the silent-promise failure the package exists to rule out.

Two consequences worth knowing before editing it:

- **`KindTime` can never satisfy `{"format":"time"}`.** JSON Schema's `time` is
  RFC 3339 *full-time*, which requires a zone offset; `KindTime` carries none by
  construction. It fails identically for the string a writer would emit, so the
  behaviour is consistent — the gap is between JSON Schema and the zone-less
  kind, not between the two paths.
- **The rendering buffer is rendered twice, on purpose.** `regexp.Match` leaks
  its argument to the heap and escape analysis is flow-insensitive, so a single
  buffer shared with the pattern check escapes on *every* temporal value even
  when the schema has no pattern. Two stack arrays keep the common case at zero
  allocations and confine the one allocation to schemas that asked for a regex.

Found by `exhaustive` (see [05-conventions.md](05-conventions.md)); pinned by
`engine/schema/temporal_test.go`, which drives the comparison through the real
ndjson writer and reader rather than a hand-written approximation.

## The proof harness (`engine/cmd/shift-bench`)

Deterministic generator (no disk I/O in the measurement), scenarios
`transform|csv|aggregate|baseline`, and `-max-rss`, which makes a run
pass/fail: exceed the ceiling and the binary exits non-zero. `make bench` uses
it on transform (64 MiB in, 100 MiB ceiling) and on aggregate with spill
(64 MiB in, 8 MiB watermark, 100k groups, 120 MiB ceiling).

**It is not a CI gate today.** The `bench` job in `.github/workflows/ci.yml`
carries `continue-on-error: true`, so a blown RSS ceiling turns the job red and
the workflow still passes — the job is there for visibility, because
benchmark-vs-base comparison on shared runners is too noisy to block on.
Making the ceiling a real gate means splitting the job in two: the `-max-rss`
runs without `continue-on-error`, the benchstat comparison keeping it. Worth
knowing before treating a green build as evidence the memory bound held.

`baseline` is the naive buffered implementation, kept deliberately: it
quantifies what the engine saves (131×/2.1× at 256 MiB).

The harness generates its input lazily inside `Read`, so it runs inside the
read stage's timed region and its cost is billed to parsing. It formats by
hand for that reason, byte-identically to the `fmt` version it replaced, held
there by `TestGeneratorMatchesFmt` (TC-065). Do not reintroduce `fmt` on that
path: it was 22% of the CPU profile and 100% of the reported allocations.

## Known follow-ups

Tracked as GitHub issues #1–#3: the tokenizer is 44% of transform cost (the
read *stage* is 54%; the older 63% figure counted the harness's generator),
float parse allocates, aggregate merge accounting. Issue #4 (float sum
precision) is closed by the exact accumulator above. Numbers and profiles:
`docs/bench-M1.md` under "Perf sprint baseline".
