// Package task holds the runner's task model and the in-memory result
// ring. The ring is a dashboard convenience, not durable state — durable
// task truth belongs to the hub (ADR-0002/0008).
package task

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"
)

// StepCapture is a bounded, secret-redacted sample of the records leaving
// one flow step, collected in test mode for post-run inspection (M5c). It
// is payload data, so it lives only on the runner (never the hub) and only
// as long as the task stays in the in-memory ring.
type StepCapture struct {
	StepID  string            `json:"step_id"`
	Records []json.RawMessage `json:"records"`
	More    bool              `json:"more,omitempty"` // the step produced more than the sample
}

// State is a task's lifecycle phase.
type State string

// Task states. Waiting means admission is blocked on resource capacity
// (ADR-0005) — the only queueing the runner does.
const (
	StateWaiting   State = "waiting"
	StateRunning   State = "running"
	StateCompleted State = "completed"
	StateFailed    State = "failed"
)

// OpStat mirrors engine per-operator stats in API form. StepID is the flow
// step id (v2 graph) or the synthesized linear id (source, op0…, sink).
type OpStat struct {
	Name       string  `json:"name"`
	StepID     string  `json:"step_id,omitempty"`
	RecordsIn  int64   `json:"records_in"`
	RecordsOut int64   `json:"records_out"`
	Seconds    float64 `json:"seconds"`
	// Batches is how many batches passed through. A step whose batch count
	// approaches its record count is paying per-record overhead — the
	// clearest sign that batching has gone wrong. The engine already measured
	// this; it was being dropped in this conversion.
	Batches int64 `json:"batches,omitempty"`
	// WallSeconds is INCLUSIVE of every upstream step; Seconds is this step's
	// own work. WallSeconds minus Seconds is time spent waiting, which is
	// frequently the real bottleneck and is invisible from Seconds alone.
	WallSeconds float64 `json:"wall_seconds,omitempty"`
	// Bytes is the approximate payload size at this step. Exact at the source;
	// approximate downstream, because operators share the flowing batch's
	// arena, so a step that rebuilds records also counts bytes written
	// upstream. Read the source's figure as the flow's true input size.
	Bytes int64 `json:"bytes,omitempty"`
}

// Phases are the wall-clock spans of one execution OUTSIDE the pipeline —
// the "where did the time actually go" record (ADR-0020).
//
// Fixed width: a handful of numbers per task, so it rides the execution
// report at any throughput rather than needing a log pipeline. AdmissionMS is
// the one that answers a question nothing else can — a task held on resource
// capacity (ADR-0005) is invisible in every other measurement, so a runner at
// its memory ceiling just looks "slow" without it.
type Phases struct {
	AdmissionMS float64 `json:"admission_ms,omitempty"` // queued on capacity before running
	BindMS      float64 `json:"bind_ms,omitempty"`      // connector checkout/spawn + pipeline build
	RunMS       float64 `json:"run_ms,omitempty"`       // the pipeline itself
	TotalMS     float64 `json:"total_ms,omitempty"`     // submit to terminal state
}

// Task is one flow execution.
type Task struct {
	ID        string     `json:"id"`
	Flow      string     `json:"flow"`
	Benchmark bool       `json:"benchmark,omitempty"`
	State     State      `json:"state"`
	Error     string     `json:"error,omitempty"`
	Submitted time.Time  `json:"submitted"`
	Started   *time.Time `json:"started,omitempty"`
	Finished  *time.Time `json:"finished,omitempty"`

	RecordsIn     int64    `json:"records_in"`
	RecordsOut    int64    `json:"records_out"`
	SinkConfirmed int64    `json:"sink_confirmed,omitempty"`
	Ops           []OpStat `json:"ops,omitempty"`

	// Error handling (v2 flows). When a step fails and its flow declares an
	// onFailure handler, the handler runs and these record it. The task
	// still ends failed (data never reached the real sink).
	Handled      bool   `json:"handled,omitempty"`
	HandlerStep  string `json:"handler_step,omitempty"`
	HandlerError string `json:"handler_error,omitempty"`

	// Stopped records that the flow ended on a deliberate @stop terminal
	// (ADR-0031 §3) and which step requested it. The task state is
	// StateCompleted — a stop is a SUCCESS, not an error — so this marker is
	// the only thing distinguishing "ran to the end" from "the author ended it
	// early". It must not be modelled as a failure: the hub would retry a flow
	// that was deliberately stopped.
	Stopped  bool   `json:"stopped,omitempty"`
	StopStep string `json:"stop_step,omitempty"`

	// Checkpoint is the latest source position the terminal sink CONFIRMED
	// (ADR-0037), opaque to the runner and the hub alike. It exists so a
	// re-dispatched task — very possibly on a different runner — restarts
	// from where this attempt got to rather than from the beginning. Empty
	// when the flow is not resume-eligible or its source cannot resume.
	Checkpoint []byte `json:"checkpoint,omitempty"`

	// Phases records where the execution's wall time went (ADR-0020).
	// omitzero, not omitempty: omitempty has no effect on a struct, so the
	// zero Phases would serialize as a block of zeros on every task that
	// never ran — reading as "measured, and it took no time".
	Phases Phases `json:"phases,omitzero"`

	// Captured holds per-step INPUT/OUTPUT samples when capture is enabled
	// (test mode). Runner-only, redacted, ephemeral (evicted with the task).
	Captured []StepCapture `json:"captured,omitempty"`

	// Verified holds one report per @verify node (ADR-0053 §6): how many
	// records passed, how many were rejected, and under which rules. Unlike
	// Captured this is NOT runner-only — it rides the execution report to the
	// hub, which is safe precisely because it carries no values.
	Verified []VerifyReport `json:"verified,omitempty"`
}

// VerifyReason identifies WHY records were rejected: the field and the schema
// keyword that rejected it.
//
// Both halves are metadata. A field path comes from the schema the author
// pinned in the flow document, and a rule is a JSON Schema keyword from a
// fixed vocabulary. The failing VALUE is deliberately absent — this report is
// stored by the hub, which holds no payload (ADR-0016, ADR-0053 §6). An author
// who needs the values has test-mode capture (ADR-0014): bounded, redacted,
// runner-only and ephemeral, which is the right set of properties for looking
// at payload and the reason it is not reinvented here.
type VerifyReason struct {
	Path string `json:"path"`
	Rule string `json:"rule"`
}

// VerifyReasonCount is one reason and how many violations carried it. A
// record failing three rules contributes three violations and ONE rejection.
type VerifyReasonCount struct {
	VerifyReason
	Count int64 `json:"count"`
}

// VerifyReport is one @verify node's account of a run.
//
// It is counts, so its size is bounded by the SCHEMA rather than by the
// traffic: a million rejections produce the same report as ten.
type VerifyReport struct {
	Step     string `json:"step"`
	In       int64  `json:"in"`
	Passed   int64  `json:"passed"`
	Rejected int64  `json:"rejected"`
	// Reasons is ordered most-frequent first.
	Reasons []VerifyReasonCount `json:"reasons,omitempty"`
	// Overflow counts violations dropped from the breakdown once the distinct
	// (path, rule) set hit its cap — possible only where paths come from the
	// DATA (additionalProperties, array items). The totals above stay exact;
	// saying so beats a silently truncated table that reads as complete.
	Overflow int64 `json:"overflow,omitempty"`
}

// NewID returns a 16-byte random hex task id.
func NewID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand failure is unrecoverable
	}
	return hex.EncodeToString(b[:])
}

// Totals are monotonic counters across the runner's lifetime.
type Totals struct {
	Submitted int64 `json:"submitted"`
	Completed int64 `json:"completed"`
	Failed    int64 `json:"failed"`
	// Stopped counts completions that ended on a deliberate @stop. It is a
	// SUBSET of Completed, not a peer of it — Completed + Failed still totals
	// every terminal task.
	Stopped   int64 `json:"stopped"`
	Waiting   int64 `json:"waiting"`
	Running   int64 `json:"running"`
	RecordsIn int64 `json:"records_in"`
}

// Store is a bounded ring of recent tasks plus lifetime totals. Safe for
// concurrent use.
type Store struct {
	mu     sync.RWMutex
	byID   map[string]*Task
	order  []string // newest last; bounded to cap
	limit  int
	totals Totals
}

// NewStore keeps the most recent limit tasks (default 500).
func NewStore(limit int) *Store {
	if limit <= 0 {
		limit = 500
	}
	return &Store{byID: map[string]*Task{}, limit: limit}
}

// Add registers a new task (state Waiting).
func (s *Store) Add(t *Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byID[t.ID] = t
	s.order = append(s.order, t.ID)
	s.totals.Submitted++
	s.totals.Waiting++
	if len(s.order) > s.limit {
		evict := s.order[0]
		s.order = s.order[1:]
		// Waiting and Running are GAUGES — how many tasks are in flight right
		// now — unlike Submitted/Completed/Failed, which are lifetime counters.
		// Dropping a still-in-flight task without retiring its gauge leaks it
		// permanently: the record is gone, so the Update that would have
		// decremented finds nothing and returns. A long-lived runner would show
		// a Waiting/Running count that only ever climbs.
		if old, ok := s.byID[evict]; ok {
			s.retireGauge(old.State)
		}
		delete(s.byID, evict)
	}
}

// retireGauge decrements the in-flight gauge for a task leaving state st.
// Terminal states hold no gauge, so they retire to nothing.
func (s *Store) retireGauge(st State) {
	//exhaustive:ignore
	// Terminal states hold no gauge, so they retire to nothing — stated in the doc
	// comment above.
	switch st {
	case StateWaiting:
		s.totals.Waiting--
	case StateRunning:
		s.totals.Running--
	default:
	}
}

// Update mutates a task under the store lock, keeping state counters
// consistent.
func (s *Store) Update(id string, fn func(*Task)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.byID[id]
	if !ok {
		return
	}
	before := t.State
	fn(t)
	if before == t.State {
		return
	}
	// Terminal is terminal: an outcome, once recorded, stands. Without this a
	// completed task later marked failed would count in BOTH lifetime totals,
	// and since they are monotonic nothing ever takes the first one back.
	// service.run's panic guard already refuses to re-terminate a finished
	// task; this makes that guard a second line of defence rather than the only
	// one.
	//
	// Only the STATE is restored — whatever else the callback recorded (an
	// error string, a late capture) is kept. A caller with something to add
	// about a finished task is not the problem; a caller silently changing what
	// the outcome was is.
	if before == StateCompleted || before == StateFailed {
		t.State = before
		return
	}
	s.retireGauge(before)
	switch t.State {
	case StateRunning:
		s.totals.Running++
	case StateCompleted:
		s.totals.Completed++
		s.totals.RecordsIn += t.RecordsIn
		if t.Stopped {
			// Counted as well as completed, not instead of it: a stop IS a
			// completion. The separate count is what makes a deliberate stop
			// observable rather than an outcome silently folded into success
			// (ADR-0031 §3, ADR-0005 "never silently dropped").
			s.totals.Stopped++
		}
	case StateFailed:
		s.totals.Failed++
	case StateWaiting:
		// Nothing transitions BACK to waiting — it is the state a task is
		// created in. Named rather than left to a default so that adding a
		// State fails this switch instead of silently leaking the gauge that
		// retireGauge just decremented.
	}
}

// Get returns a copy of the task.
func (s *Store) Get(id string) (Task, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.byID[id]
	if !ok {
		return Task{}, false
	}
	return *t, true
}

// Recent returns up to n tasks, newest first.
func (s *Store) Recent(n int) []Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if n <= 0 || n > len(s.order) {
		n = len(s.order)
	}
	out := make([]Task, 0, n)
	for i := len(s.order) - 1; i >= 0 && len(out) < n; i-- {
		out = append(out, *s.byID[s.order[i]])
	}
	return out
}

// Totals returns lifetime counters.
func (s *Store) Totals() Totals {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.totals
}
