// Package service is the runner's task service: resource-governed
// admission (ADR-0005), connector pooling, engine pipeline execution, and
// result recording. Intakes (HTTP now, hub lease loop later) are thin
// layers over Submit (ADR-0008).
package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/aaron-au/shift/engine/format/ndjson"
	"github.com/aaron-au/shift/engine/mem"
	"github.com/aaron-au/shift/engine/record"
	"github.com/aaron-au/shift/engine/stream"
	"github.com/aaron-au/shift/runner/internal/connpool"
	"github.com/aaron-au/shift/runner/internal/flow"
	"github.com/aaron-au/shift/runner/internal/task"
)

// DefaultTaskTimeout bounds a single task when the operator sets none.
//
// Six hours is deliberately generous — it is not a performance target, it is
// the point past which "still streaming" and "wedged" have become the same
// thing to everyone except the process. The proven numbers put a 1 GB stream in
// minutes (docs/bench-M1.md), so a task still running after six hours is not a
// big file; it is a flow nobody is going to get an answer from.
//
// It exists because the alternative — no ceiling — makes a hang permanent: the
// task holds its admission reservation for the life of the runner, and ADR-0005
// makes admission the only capacity control there is.
const DefaultTaskTimeout = 6 * time.Hour

// Options configure the service.
type Options struct {
	// ConnectorDir holds shift-connector-<name> binaries.
	ConnectorDir string
	// MemBudget is the runner-wide admission budget in bytes (default 1 GiB).
	MemBudget int64
	// TaskWatermark is each task's stateful-operator budget (default 64 MiB);
	// aggregates spill beyond it.
	TaskWatermark int64
	// TaskOverhead approximates fixed per-task cost: batches in flight,
	// frames, connector buffers (default 16 MiB).
	TaskOverhead int64
	// SpillDir hosts task scratch ("" = OS temp).
	SpillDir string
	// LocateConnector resolves connectors from the hub registry
	// (verified) when ConnectorDir doesn't provide them. Optional.
	LocateConnector func(ctx context.Context, name, version string) (string, error)
	// RequireSigned disables the ConnectorDir fallback: everything must
	// come verified through LocateConnector.
	RequireSigned bool
	// TaskHistory bounds the result ring (default 500).
	TaskHistory int
	// PoolIdleTTL reaps idle connectors (default 5m).
	PoolIdleTTL time.Duration
	// TaskTimeout bounds a single task's execution. Any value <= 0 takes
	// DefaultTaskTimeout — there is no "off".
	//
	// It used to default to 0 meaning UNBOUNDED, on the reasoning that
	// streaming workloads (large CSV/EDI, DB sync) are legitimately long. That
	// reasoning is right about duration and wrong about the failure mode: a
	// task that never finishes holds its admission reservation forever, and
	// under ADR-0005 admission is the runner's only capacity control. One
	// wedged flow permanently shrinks the machine, and nothing reports it —
	// the task simply stays `running`. The engine has a real instance of this
	// today: the tee→join enrichment topology deadlocks above ~10 batches
	// (TC-029, docs/assurance/test-conformance.md).
	//
	// A deployment that genuinely wants no ceiling can still say so, by setting
	// a duration long enough to be one. That is a decision someone made, which
	// is the entire difference.
	TaskTimeout time.Duration
}

func (o *Options) defaults() {
	if o.MemBudget <= 0 {
		o.MemBudget = 1 << 30
	}
	if o.TaskTimeout <= 0 {
		o.TaskTimeout = DefaultTaskTimeout
	}
	if o.TaskWatermark <= 0 {
		o.TaskWatermark = 64 << 20
	}
	if o.TaskOverhead <= 0 {
		o.TaskOverhead = 16 << 20
	}
}

// Service executes flows. Create with New, stop with Close.
type Service struct {
	opts  Options
	gov   *mem.Governor
	pool  *connpool.Pool
	store *task.Store

	// baseCtx is the parent of every task context; cancel is fired by Close
	// so draining force-aborts tasks whose connectors are wedged.
	baseCtx context.Context
	cancel  context.CancelFunc

	mu       sync.Mutex
	released chan struct{} // closed+swapped on every capacity release
	draining bool
	wg       sync.WaitGroup

	bench *benchState
}

// New builds a service.
func New(opts Options) *Service {
	opts.defaults()
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		opts: opts,
		gov:  mem.New(opts.MemBudget),
		pool: connpool.New(connpool.Options{
			Dir:           opts.ConnectorDir,
			Locate:        opts.LocateConnector,
			RequireSigned: opts.RequireSigned,
			IdleTTL:       opts.PoolIdleTTL,
		}),
		store:    task.NewStore(opts.TaskHistory),
		released: make(chan struct{}),
		bench:    &benchState{},
		baseCtx:  ctx,
		cancel:   cancel,
	}
}

// taskCost is the admission reservation for one task.
func (s *Service) taskCost() int64 { return s.opts.TaskWatermark + s.opts.TaskOverhead }

// Submit validates the flow, registers a task, and runs it asynchronously.
// It returns the task id immediately; admission may hold the task in
// "waiting" until capacity frees (resource-based, never a count cap —
// ADR-0005).
func (s *Service) Submit(doc *flow.Document, benchmark bool) (string, error) {
	return s.SubmitWith(doc, SubmitOpts{Benchmark: benchmark})
}

// SubmitOpts carries per-task execution options that the lease path
// supplies but the simple (dashboard/benchmark) path does not.
type SubmitOpts struct {
	// Benchmark marks a synthetic capacity-benchmark task.
	Benchmark bool
	// SecretValues are the resolved secret plaintexts for this task. They
	// are used only to redact any value that leaks into an error string or
	// error-handler record (ADR-0010: secrets never in logs). Never stored.
	SecretValues []string
	// Capture turns on per-step INPUT/OUTPUT data capture (test mode). The
	// sample stays runner-side, redacted, and ephemeral.
	Capture bool
	// CaptureMax bounds the sampled records per step (default 20).
	CaptureMax int
	// Test runs this as a TEST execution (ADR-0048): the test-only shapes
	// become live — @inject emits its records, @probe taps the stream, @mock
	// stands in for a sink. Deployed (false) all three are inert.
	//
	// Separate from Capture on purpose. Capture asks "show me what flowed";
	// Test says "this is not production", which changes what the flow DOES.
	// Folding them together would mean turning on capture silently stopped a
	// sink from writing.
	Test bool
	// WebhookBody is the inbound request body bound as the flow's source
	// when its source is the built-in @webhook (ADR-0016 direct execution).
	// Required for such flows; ignored otherwise.
	WebhookBody []byte
	// OnDone, when set, is called once with the recorded task after it
	// reaches a terminal state. It replaces polling the store from outside:
	// the async trigger paths use it to report execution metadata to the
	// hub. It runs on its own goroutine, so a slow report cannot hold the
	// task's goroutine (and therefore cannot delay drain).
	OnDone func(t task.Task)
	// ResumeFrom is the opaque source position a re-dispatched task restarts
	// at (ADR-0037). Empty means "from the beginning" — the behaviour of every
	// first attempt and of every non-resumable source.
	ResumeFrom []byte
	// ResumeConnector and ResumeVersion identify the connector build that
	// produced ResumeFrom. The runner refuses to resume when they do not match
	// the build it is about to use: a cursor is opaque, so an older one read
	// under a newer build could resolve to a DIFFERENT position and resume at
	// the wrong place with nothing downstream able to notice. A refusal costs
	// a full replay, which is slower and correct.
	ResumeConnector string
	ResumeVersion   string
	// OnCheckpoint, when set, receives a resume position each time the
	// terminal sink CONFIRMS the batch it covers, along with the connector
	// build that produced it. The runner forwards all three to the hub, which
	// is where they become durable and where a replacement runner reads them.
	// The identity travels with the cursor because a cursor is only meaningful
	// to the build that emitted it.
	OnCheckpoint func(cur []byte, connector, version string)
	// Response, when set, is where the built-in @response sink streams the
	// flow's terminal output (NDJSON) to return it to the caller of a
	// synchronous direct execution (ADR-0016; payload never touches the hub).
	// The caller bounds it (mirrors the @webhook body cap). Ignored unless the
	// flow terminates at @response.
	Response io.Writer
}

// SubmitWith registers and runs a task asynchronously with explicit options,
// returning the task id immediately (poll /api/tasks/{id} for the result).
func (s *Service) SubmitWith(doc *flow.Document, o SubmitOpts) (string, error) {
	id, err := s.register(doc, o)
	if err != nil {
		return "", err
	}
	go s.run(id, doc, o)
	return id, nil
}

// RunSync registers and runs a task inline (in the caller's goroutine),
// blocking until it reaches a terminal state, then returns the recorded task.
// It is the synchronous request-reply intake: paired with a @response sink and
// SubmitOpts.Response, the pipeline output is streamed to the caller before
// this returns (ADR-0016 direct execution; payload never touches the hub).
// Admission still applies — a busy runner holds the call until capacity frees.
func (s *Service) RunSync(doc *flow.Document, o SubmitOpts) (task.Task, error) {
	id, err := s.register(doc, o)
	if err != nil {
		return task.Task{}, err
	}
	s.run(id, doc, o)
	t, _ := s.store.Get(id)
	return t, nil
}

// register validates the flow, rejects work while draining, and adds a waiting
// task to the store. It reserves the WaitGroup slot both run paths release.
func (s *Service) register(doc *flow.Document, o SubmitOpts) (string, error) {
	if err := doc.Validate(); err != nil {
		return "", err
	}
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return "", errors.New("service: runner is draining")
	}
	s.wg.Add(1)
	s.mu.Unlock()

	t := &task.Task{
		ID:        task.NewID(),
		Flow:      doc.Name,
		Benchmark: o.Benchmark,
		State:     task.StateWaiting,
		Submitted: time.Now(),
	}
	s.store.Add(t)
	return t.ID, nil
}

func (s *Service) run(id string, doc *flow.Document, o SubmitOpts) {
	defer s.wg.Done()

	// Registered BEFORE the panic guard so it runs AFTER it (defers are
	// LIFO): the callback must see the final state, including a task the
	// guard failed.
	if o.OnDone != nil {
		defer func() {
			if t, ok := s.store.Get(id); ok {
				go o.OnDone(t)
			}
		}()
	}

	// Build the redactor first so the panic guard can scrub any secret value
	// out of a recovered panic message before it is recorded/reported.
	redact := newRedactor(o.SecretValues)

	// Panic safety: a crafted plan (e.g. a validation gap reaching the
	// panicking record.MustParsePath) must fail THIS task only — never crash
	// the shared runner process and every other tenant's in-flight work. Task
	// goroutines have no other recovery boundary.
	defer func() {
		if r := recover(); r != nil {
			end := time.Now()
			s.store.Update(id, func(t *task.Task) {
				if t.State == task.StateCompleted {
					return
				}
				t.State = task.StateFailed
				t.Finished = &end
				t.Error = redact(fmt.Sprintf("task aborted (panic): %v", r))
			})
		}
	}()

	// Per-task context: derived from the service base context (cancelled on
	// drain) with an optional wall-clock timeout. Cancelling it aborts the
	// connector subprocess RPC streams, so a hung connector cannot hold its
	// admission reservation indefinitely (ADR-0005).
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	// Always bounded: defaults() guarantees a positive TaskTimeout, so there is
	// no arm here that runs a task without a ceiling.
	ctx, cancel = context.WithTimeout(s.baseCtx, s.opts.TaskTimeout)
	defer cancel()

	// Admission: reserve or wait for a release. The wait is unbounded by
	// design — capacity, not a count, is the limit (ADR-0005) — but honors
	// ctx so a draining service unblocks it. Capture the wakeup channel BEFORE
	// testing capacity: a release between the test and the wait would otherwise
	// fire on the old channel and be missed (lost wakeup), stranding the task.
	cost := s.taskCost()
	// Admission wait is the span nothing else can show: a task held on
	// resource capacity (ADR-0005) looks simply "slow" in every other
	// measurement, so a runner sitting at its memory ceiling is
	// indistinguishable from a slow integration without this.
	admissionStart := time.Now()
	for {
		s.mu.Lock()
		ch := s.released
		s.mu.Unlock()
		if s.gov.TryReserve(cost) {
			break
		}
		select {
		case <-ch:
		case <-ctx.Done():
			end := time.Now()
			s.store.Update(id, func(t *task.Task) {
				t.State = task.StateFailed
				t.Finished = &end
				t.Error = "admission aborted: " + ctx.Err().Error()
			})
			return
		}
	}
	defer func() {
		s.gov.Release(cost)
		s.mu.Lock()
		close(s.released)
		s.released = make(chan struct{})
		s.mu.Unlock()
	}()

	now := time.Now()
	admissionMS := float64(now.Sub(admissionStart).Nanoseconds()) / 1e6
	s.store.Update(id, func(t *task.Task) {
		t.State = task.StateRunning
		t.Started = &now
		t.Phases.AdmissionMS = admissionMS
	})

	var sampler *captureSampler
	if o.Capture {
		sampler = newCaptureSampler(o.CaptureMax, redact)
	}
	runStart := time.Now()
	res, err := s.execute(ctx, doc, redact, sampler, o)
	end := time.Now()
	runMS := float64(end.Sub(runStart).Nanoseconds()) / 1e6
	s.store.Update(id, func(t *task.Task) {
		t.Finished = &end
		t.Phases.RunMS = runMS
		t.Phases.BindMS = res.bindMS
		t.Phases.TotalMS = float64(end.Sub(t.Submitted).Nanoseconds()) / 1e6
		t.Captured = res.captured // useful on success and failure alike
		// Verification counts are recorded on FAILURE as well as success: a
		// run that died at its sink still learned something true about the
		// records that reached the verify node, and "how much of it was
		// valid" is exactly the question asked after a failure.
		t.Verified = res.verified
		if err != nil {
			t.State = task.StateFailed
			t.Error = redact(err.Error())
			t.Handled = res.handled
			t.HandlerStep = res.handlerStep
			t.HandlerError = res.handlerErr
			// Recorded on FAILURE above all: this is the path the hub
			// re-dispatches, and the cursor is the whole point of having
			// taken it (ADR-0037).
			t.Checkpoint = res.checkpoint
			return
		}
		t.State = task.StateCompleted
		t.Stopped = res.stopped
		t.StopStep = res.stopStep
		t.SinkConfirmed = res.confirmed
		t.RecordsOut = res.rep.RecordsOut
		if len(res.rep.Ops) > 0 {
			t.RecordsIn = res.rep.Ops[0].RecordsIn
		}
		for _, op := range res.rep.Ops {
			t.Ops = append(t.Ops, task.OpStat{
				Name:        op.Name,
				StepID:      op.Name, // Apply/New/Run label every op by its step id
				RecordsIn:   op.RecordsIn,
				RecordsOut:  op.RecordsOut,
				Seconds:     float64(op.Nanos) / 1e9,
				Batches:     op.Batches,
				WallSeconds: float64(op.WallNanos) / 1e9,
				Bytes:       op.Bytes,
			})
		}
	})
}

// execResult carries an execution's outcome, including whether an error
// was routed to an onFailure handler and whether the flow ended on a
// deliberate @stop.
type execResult struct {
	rep         stream.Report
	confirmed   int64
	handled     bool
	handlerStep string
	handlerErr  string
	stopped     bool
	stopStep    string
	// bindMS is connector checkout/spawn plus pipeline build — the setup cost
	// before any record moves. It separates "the connector was slow to start"
	// from "the data was slow", which the run span alone conflates.
	bindMS float64
	// checkpoint is the latest sink-confirmed resume position (ADR-0037), or
	// nil when the flow is not resume-eligible or the source reported none.
	checkpoint []byte
	captured   []task.StepCapture
	// verified is one report per @verify node (ADR-0053 §6): counts and
	// rejection reasons, no values, so it may travel to the hub.
	verified []task.VerifyReport
}

// classify resolves an execution's terminal result (ADR-0031 §1) and folds a
// deliberate @stop into the result as a SUCCESS. Every execution path funnels
// through here so a stop cannot be mistaken for a failure on one path and not
// another — that mistake is precisely what would get a deliberately-ended flow
// retried, or dead-lettered as if it had gone wrong.
func classify(ctx context.Context, res *execResult, runErr error) error {
	// An already-recorded stop is final. The fan-out executor resolves the
	// outcome itself — only it can tell its own teardown cancel from the
	// caller's — and reports a stop on the FanoutReport with a NIL error.
	// Re-running the rule over that nil would not merely fail to see the stop:
	// if the caller's context happened to be done too (a client timeout racing
	// the stop), rule 3 would promote it to a genuine cancellation and fail a
	// task the author deliberately ended.
	if res.stopped {
		return nil
	}
	out := stream.Classify(ctx, runErr)
	res.stopped, res.stopStep = out.Stopped, out.StopStep
	return out.Err
}

// failingStep names the step an error is tagged to, or "" when it carries no
// step tag. The engine tags by step id (ADR-0013), never by string parsing.
func failingStep(err error) string {
	if oe, ok := errors.AsType[*stream.OpError](err); ok {
		return oe.Op
	}
	return ""
}

// execute binds connectors, runs the compiled pipeline, and on failure
// routes to the failing step's error handler (v2 onFailure), if any. When
// sampler is non-nil, per-step INPUT/OUTPUT samples are collected.
func (s *Service) execute(ctx context.Context, doc *flow.Document, redact func(string) string, sampler *captureSampler, o SubmitOpts) (execResult, error) {
	plan, err := doc.Plan()
	if err != nil {
		return execResult{}, err
	}
	if plan.Multi {
		// v3 fan-out/fan-in (ADR-0029): compile the DAG onto the engine's
		// multi-path executors (concat/tee/router/join).
		return s.executeMulti(ctx, doc, plan, redact, sampler, o)
	}
	srcStep := plan.Main[0]
	sinkStep := plan.Main[len(plan.Main)-1]

	bindStart := time.Now()
	src, srcCleanup, srcInfo, err := s.bindSourceInfo(srcStep, o)
	if err != nil {
		return execResult{}, err
	}
	defer srcCleanup()

	sink, confirmed, sinkCleanup, err := s.bindSink(sinkStep, o)
	if err != nil {
		return execResult{}, err
	}
	defer sinkCleanup()

	taskGov := mem.New(s.opts.TaskWatermark)
	base := stream.New(src, srcStep.ID)
	if sampler != nil {
		base = base.WithSampler(sampler) // wire before ops are appended
	}
	// Resume positions are recorded only for plans where a position is
	// MEANINGFUL (ADR-0037). flow.Resumable rejects blocking operators, whose
	// first confirmed write already reports end-of-input while most output is
	// still pending, and whose partial state cannot be rebuilt from a suffix.
	// A resumable plan over a non-resumable source costs nothing: the source
	// reports no position and nothing is recorded.
	var checkpoint []byte
	if flow.Resumable(plan) {
		base = base.WithCheckpoint(func(cur []byte) {
			checkpoint = cur
			if o.OnCheckpoint != nil {
				o.OnCheckpoint(cur, srcInfo.Name, srcInfo.Version)
			}
		})
	}
	p, err := flow.Apply(doc, base, flow.CompileOptions{Gov: taskGov, SpillDir: s.opts.SpillDir, Test: o.Test})
	if err != nil {
		return execResult{}, err
	}
	// Bind is everything up to the first pull: connector checkout or spawn,
	// plus pipeline construction.
	bindMS := float64(time.Since(bindStart).Nanoseconds()) / 1e6
	rep, runErr := p.Run(ctx, sink, sinkStep.ID)
	res := execResult{rep: rep, confirmed: confirmed(), checkpoint: checkpoint, bindMS: bindMS}
	if sampler != nil {
		res.captured = sampler.result()
	}
	runErr = classify(ctx, &res, runErr)
	if runErr == nil {
		return res, nil
	}

	// Error routing: identify the failing step (the OpError tag) and, if the
	// flow declares an onFailure handler covering it, run the handler with a
	// payload-free, redacted error record. The task still fails.
	failStep := failingStep(runErr)
	if h := plan.HandlerFor(failStep); h != nil {
		res.handled = true
		res.handlerStep = h.ID
		if herr := s.runHandler(ctx, h, doc.Name, failStep, redact(runErr.Error())); herr != nil {
			res.handlerErr = redact(herr.Error())
		}
	}
	return res, runErr
}

// discardSink is the built-in @discard terminal: it reads the stream and drops
// it, counting records so the execution report is still honest. Connector-free
// and side-effect-free — it lets a flow whose work is entirely source-side
// (e.g. an SFTP mkdir emitting only a status record) terminate validly.
type discardSink struct{ n int64 }

func (d *discardSink) Write(_ context.Context, b *record.Batch) error {
	d.n += int64(b.Len())
	return nil
}

func (d *discardSink) Close() error { return nil }

// stopSink is the built-in @stop terminal (ADR-0031 §3): reaching it ends the
// flow early and deliberately, as a success. The first batch to arrive raises
// stream.ErrStopRequested, which Pipeline.Run tags with this step's id and
// which stream.Classify resolves to a stopped-not-failed outcome.
//
// The distinction from @discard is the point: @discard drops records and lets
// the stream run to its natural end; @stop terminates the execution. A flow
// that merely wants to throw records away wants @discard.
//
// A stop that never fires (no record is ever routed here) leaves the flow
// completely unaffected — Write is simply never called.
type stopSink struct{}

func (*stopSink) Write(_ context.Context, _ *record.Batch) error { return stream.ErrStopRequested }
func (*stopSink) Close() error                                   { return nil }

// responseSink is the built-in @response terminal: it serializes the flow's
// terminal stream as NDJSON to the caller-supplied writer (bounded by the
// caller), so a synchronous direct execution returns its result to the
// requestor. When no writer is supplied (e.g. a @response flow submitted on the
// async path), it degrades to a counting drop — same as @discard — so the flow
// still runs validly. The payload never touches the hub (runner-side egress).
type responseSink struct {
	w *ndjson.Writer
	n int64
}

func newResponseSink(w io.Writer) *responseSink {
	if w == nil {
		w = io.Discard
	}
	return &responseSink{w: ndjson.NewWriter(w)}
}

func (r *responseSink) Write(ctx context.Context, b *record.Batch) error {
	if err := r.w.Write(ctx, b); err != nil {
		return err
	}
	r.n += int64(b.Len())
	return nil
}

func (r *responseSink) Close() error { return r.w.Close() }

// runHandler delivers a single error record to a v2 onFailure handler (a
// sink action). The record is metadata only — flow, failing step, error,
// timestamp — never the payload the hub must not see (doctrine).
func (s *Service) runHandler(ctx context.Context, h *flow.Step, flowName, failStep, errMsg string) error {
	proc, err := s.pool.Get(s.baseCtx, h.Connector, h.Version) // pooled process lifetime, not task ctx
	if err != nil {
		return err
	}
	defer s.pool.Put(h.Connector, h.Version)
	sink := proc.Sink(h.Action, h.Config)

	b := errorRecord(flowName, failStep, errMsg, time.Now().UTC().Format(time.RFC3339))
	if err := sink.Write(ctx, b); err != nil {
		_ = sink.Close()
		return err
	}
	return sink.Close()
}

// errorRecord builds the single, payload-free record handed to an
// onFailure handler: flow, failing step, (already-redacted) error, and a
// timestamp. It never contains any of the flow's payload data.
func errorRecord(flowName, failStep, errMsg, at string) *record.Batch {
	b := record.NewBatch()
	bld := b.Builder()
	bld.BeginMap()
	bld.KeyLiteral("flow")
	bld.StringLiteral(flowName)
	bld.KeyLiteral("step")
	bld.StringLiteral(failStep)
	bld.KeyLiteral("error")
	bld.StringLiteral(errMsg)
	bld.KeyLiteral("at")
	bld.StringLiteral(at)
	bld.EndMap()
	b.Append(bld.Finish())
	return b
}

// newRedactor returns a function that masks each non-empty secret value in
// a string. Zero secrets yields the identity function.
func newRedactor(values []string) func(string) string {
	pairs := make([]string, 0, len(values)*2)
	for _, v := range values {
		if v != "" {
			pairs = append(pairs, v, "***")
		}
	}
	if len(pairs) == 0 {
		return func(s string) string { return s }
	}
	return strings.NewReplacer(pairs...).Replace
}

// Status is the runner-wide snapshot for the API/dashboard.
type Status struct {
	Governor struct {
		Budget int64 `json:"budget"`
		Used   int64 `json:"used"`
		Peak   int64 `json:"peak"`
	} `json:"governor"`
	TaskCost   int64             `json:"task_cost"`
	MaxByMem   int64             `json:"max_concurrent_by_mem"`
	Totals     task.Totals       `json:"totals"`
	Connectors []connpool.Status `json:"connectors"`
	Benchmark  *CapacityReport   `json:"benchmark,omitempty"`
	BenchBusy  bool              `json:"benchmark_running"`
	Tiered     *TieredReport     `json:"tiered,omitempty"`
	TieredBusy bool              `json:"tiered_running"`
}

// Status snapshots the service.
func (s *Service) Status() Status {
	var st Status
	st.Governor.Budget = s.gov.Budget()
	st.Governor.Used = s.gov.Used()
	st.Governor.Peak = s.gov.Peak()
	st.TaskCost = s.taskCost()
	st.MaxByMem = s.gov.Budget() / s.taskCost()
	st.Totals = s.store.Totals()
	st.Connectors = s.pool.Snapshot()
	st.Benchmark, st.BenchBusy = s.bench.snapshot()
	st.Tiered, st.TieredBusy = s.bench.snapshotTiered()
	return st
}

// Tasks lists recent tasks, newest first.
func (s *Service) Tasks(n int) []task.Task { return s.store.Recent(n) }

// Task fetches one task.
func (s *Service) Task(id string) (task.Task, bool) { return s.store.Get(id) }

// Close drains: no new submissions, waits for running tasks (bounded by
// timeout), then shuts the connector pool down.
func (s *Service) Close(timeout time.Duration) error {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()

	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		// Graceful window elapsed: force-abort stragglers by cancelling every
		// task context (kills wedged connector RPCs), then give them a short
		// bounded grace to unwind and release their reservations.
		s.cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}
	return s.pool.Close()
}
