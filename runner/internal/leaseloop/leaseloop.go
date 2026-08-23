// Package leaseloop is the runner's hub intake (M3b, ADR-0008): a loop
// that leases tasks from the hub queue and submits them to the same task
// service the local HTTP intake uses. Claiming is capacity-gated
// (ADR-0005): the loop only leases when the memory governor has headroom
// for another task, so work queues at the hub — where any runner can take
// it — never inside a busy runner.
package leaseloop

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aaron-au/shift/pkg/flowdoc"
	"github.com/aaron-au/shift/runner/internal/bind"
	"github.com/aaron-au/shift/runner/internal/hubclient"
	"github.com/aaron-au/shift/runner/internal/service"
	"github.com/aaron-au/shift/runner/internal/task"
)

// Options configure the loop.
type Options struct {
	// Client is the registered hub client.
	Client *hubclient.Client
	// Service executes the leased flows.
	Service *service.Service
	// LeaseWait is the long-poll window per lease request (default 20s).
	LeaseWait time.Duration
	// HeadroomPoll is the re-check interval while the runner is at
	// capacity (default 250ms).
	HeadroomPoll time.Duration
	// TaskPoll is the local completion poll interval (default 100ms).
	TaskPoll time.Duration
}

// Loop leases and executes hub tasks until its context ends.
type Loop struct {
	opts    Options
	secrets *bind.Binder

	wg     sync.WaitGroup
	active atomic.Int64
	leased atomic.Int64
	errs   atomic.Int64
}

// New builds a loop.
func New(opts Options) *Loop {
	if opts.LeaseWait <= 0 {
		opts.LeaseWait = 20 * time.Second
	}
	if opts.HeadroomPoll <= 0 {
		opts.HeadroomPoll = 250 * time.Millisecond
	}
	if opts.TaskPoll <= 0 {
		opts.TaskPoll = 100 * time.Millisecond
	}
	return &Loop{opts: opts, secrets: bind.New(hubFetch(opts.Client))}
}

// hubFetch wires the binder to the hub's one-round-trip task-config call.
//
// The grant comes STRAIGHT THROUGH from the lease (ADR-0055): a queued task
// already holds the capability the hub issued in the claim transaction, so
// this path never asks for one. The flow name is unused here for the same
// reason — it is what the non-queue paths authorize against, and a queued task
// authorizes against its live lease instead.
func hubFetch(c *hubclient.Client) bind.Fetch {
	if c == nil {
		return nil
	}
	return bind.FetchFrom(
		func(ctx context.Context, g bind.Grant, _ string, conns, secrets []string) (map[string]hubclient.Connection, map[string]string, error) {
			return c.ResolveTaskConfig(ctx, hubclient.TaskGrant(g), conns, secrets)
		},
		func(hc hubclient.Connection) bind.Connection {
			return bind.Connection{Connector: hc.Connector, Config: hc.Config}
		})
}

// Status is the intake's dashboard snapshot.
type Status struct {
	Active      int64 `json:"active"`
	TotalLeased int64 `json:"total_leased"`
	Errors      int64 `json:"errors"`
}

// Status snapshots the loop.
func (l *Loop) Status() Status {
	return Status{Active: l.active.Load(), TotalLeased: l.leased.Load(), Errors: l.errs.Load()}
}

// Run leases until ctx ends, then waits for in-flight tasks to report.
func (l *Loop) Run(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		if !l.headroom() {
			sleep(ctx, l.opts.HeadroomPoll)
			continue
		}
		task, ttl, err := l.opts.Client.Lease(ctx, l.opts.LeaseWait)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			l.errs.Add(1)
			slog.Warn("lease request failed, backing off",
				"event", "runner.lease.failed", "error", err.Error(), "retry_in", backoff.String())
			sleep(ctx, backoff)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		if task == nil {
			continue // empty long-poll window
		}
		l.leased.Add(1)
		l.active.Add(1)
		l.wg.Go(func() {
			defer l.active.Add(-1)
			l.execute(ctx, task, ttl)
		})
	}
	l.wg.Wait()
}

// headroom reports whether the governor can admit another task without
// waiting — leasing beyond that would strand hub work behind this runner.
func (l *Loop) headroom() bool {
	st := l.opts.Service.Status()
	return st.Governor.Used+st.TaskCost <= st.Governor.Budget
}

// execute runs one leased task: submit to the service, heartbeat while it
// runs, then report the terminal state to the hub.
func (l *Loop) execute(ctx context.Context, t *hubclient.LeasedTask, ttl time.Duration) {
	// DEBUG, not INFO: one record per task is real volume on a busy runner,
	// and "a task was leased" is only interesting when something went wrong
	// with it — in which case the terminal record says so (ADR-0046).
	slog.Debug("task leased", "event", "task.leased",
		"task", t.ID, "flow", t.FlowName, "attempt", t.Attempt)
	doc, err := flowdoc.Parse(t.Document)
	if err == nil {
		// Step idempotency (ADR-0002): the sink sees a key that is stable
		// across re-dispatched attempts of the same task, so at-least-once
		// delivery cannot double side effects on idempotent receivers.
		//
		// Under fan-out WithSinkConfig derives a per-sink key from this one
		// (ADR-0029 §5, issue #61): two side-effecting sinks writing the SAME
		// target under one key means the second write dedupes against the
		// first and is silently lost.
		key := t.IdempotencyKey
		if key == "" {
			key = t.ID
		}
		doc, err = doc.WithSinkConfig(map[string]any{flowdoc.IdempotencyKeyField: key})
	}
	if err != nil {
		l.report(t.ID, func(ctx context.Context) error {
			return l.opts.Client.Fail(ctx, t.ID, "invalid flow document: "+err.Error())
		})
		return
	}

	// Documents arrive from the hub with inert {"$secret": name} refs;
	// plaintext exists only here, per task, never in the queue or logs.
	//
	// Exactly ONE Apply per attempt, and the grant is single-use (ADR-0055
	// §2): a second resolution against the same grant is refused, which is why
	// this call must stay the only one on this path. A re-dispatched attempt
	// gets a fresh grant from its own claim.
	doc, secretValues, err := l.secrets.Apply(ctx, bind.Grant(t.Grant), doc)
	if err != nil {
		l.report(t.ID, func(ctx context.Context) error {
			// err carries secret names only, never values.
			return l.opts.Client.Fail(ctx, t.ID, "secret resolution: "+err.Error())
		})
		return
	}

	// checkpoint holds the latest sink-confirmed resume position (ADR-0037).
	// The engine callback runs on the task goroutine and the heartbeat reads
	// it from this one, so it needs a mutex — a torn cursor would be handed
	// to a connector as a position it never emitted.
	var cpMu sync.Mutex
	var checkpoint []byte
	var cpConnector, cpVersion string

	// SecretValues let the service redact any secret that leaks into an
	// error string or error-handler record; they are never stored.
	// ResumeFrom restarts a re-dispatched task where the last attempt's sink
	// got to, rather than from the beginning; empty on a first attempt.
	localID, err := l.opts.Service.SubmitWith(doc, service.SubmitOpts{
		SecretValues: secretValues,
		// Whether this is a test execution is the HUB's statement, carried on
		// the lease (ADR-0048 §3). A runner that decided for itself could stop
		// a sink writing by calling its own work a test.
		Test:            t.Test,
		ResumeFrom:      t.Checkpoint,
		ResumeConnector: t.CheckpointConnector,
		ResumeVersion:   t.CheckpointVersion,
		OnCheckpoint: func(cur []byte, connector, version string) {
			cpMu.Lock()
			checkpoint, cpConnector, cpVersion = cur, connector, version
			cpMu.Unlock()
		},
	})
	if err != nil {
		l.report(t.ID, func(ctx context.Context) error {
			return l.opts.Client.Fail(ctx, t.ID, err.Error())
		})
		return
	}

	hb := time.NewTicker(max(ttl/3, 500*time.Millisecond))
	defer hb.Stop()
	poll := time.NewTicker(l.opts.TaskPoll)
	defer poll.Stop()
	leaseHeld := true
	done := ctx.Done()

	for {
		select {
		case <-hb.C:
			if !leaseHeld {
				continue
			}
			// Send the latest confirmed position with the heartbeat. Sending
			// the same cursor twice is harmless (the hub overwrites), and
			// sending none leaves the stored one untouched — so a source that
			// cannot resume heartbeats exactly as before.
			cpMu.Lock()
			cur, srcConnector, srcVersion := checkpoint, cpConnector, cpVersion
			cpMu.Unlock()
			hctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := l.opts.Client.HeartbeatWithCheckpoint(hctx, t.ID, cur, srcConnector, srcVersion)
			cancel()
			if errors.Is(err, hubclient.ErrLeaseLost) {
				// The hub re-dispatched (we were presumed dead). Keep the
				// local task running to completion — idempotency keys make
				// the duplicate side-effect-free — but stop reporting.
				leaseHeld = false
				l.errs.Add(1)
				slog.Warn("lease lost mid-run", "event", "task.lease_lost", "task", t.ID, "flow", t.FlowName)
			} else if err != nil {
				l.errs.Add(1)
				slog.Warn("heartbeat failed", "event", "task.heartbeat_failed",
					"task", t.ID, "flow", t.FlowName, "error", err.Error())
			}
		case <-poll.C:
			lt, ok := l.opts.Service.Task(localID)
			if !ok {
				l.report(t.ID, func(ctx context.Context) error {
					return l.opts.Client.Fail(ctx, t.ID, "task evicted from runner store")
				})
				return
			}
			switch lt.State {
			case task.StateCompleted:
				if leaseHeld {
					res := resultOf(lt, localID)
					slog.Info("task completed", "event", "task.completed",
						"task", t.ID, "flow", t.FlowName,
						"records_in", res.RecordsIn, "records_out", res.RecordsOut)
					l.report(t.ID, func(ctx context.Context) error {
						return l.opts.Client.Complete(ctx, t.ID, res)
					})
				}
				return
			case task.StateFailed:
				if leaseHeld {
					msg := lt.Error
					if lt.Handled {
						// The failure was routed to an onFailure handler; note
						// it in the durable record the hub keeps (metadata only).
						msg = fmt.Sprintf("%s (handled by onFailure step %q)", msg, lt.HandlerStep)
						if lt.HandlerError != "" {
							msg += "; handler error: " + lt.HandlerError
						}
					}
					slog.Warn("task failed", "event", "task.failed",
						"task", t.ID, "flow", t.FlowName,
						"handled", lt.Handled, "handler_step", lt.HandlerStep, "error", msg)
					l.report(t.ID, func(ctx context.Context) error {
						return l.opts.Client.Fail(ctx, t.ID, msg)
					})
				}
				return
			case task.StateWaiting, task.StateRunning:
				// Not terminal yet: keep heartbeating.
			}
		case <-done:
			// Drain: the service finishes the task; heartbeats and reports
			// run on background contexts, so just stop selecting on ctx.
			done = nil
		}
	}
}

// resultOf converts a completed runner task into the hub's execution report.
//
// It is a free function rather than inline in the loop so it is testable
// WITHOUT executing a flow: the surrounding loop only reaches that branch by
// spawning a real connector subprocess, and those tests are deliberately
// skipped under SHIFT_COVERAGE for being timing-dependent (scripts/coverage.sh).
// The conversion is exactly the part worth pinning — a field silently dropped
// here is a metric that never reaches the hub, and nothing downstream would
// report its absence.
func resultOf(lt task.Task, localID string) hubclient.Result {
	res := hubclient.Result{
		RecordsIn:     lt.RecordsIn,
		RecordsOut:    lt.RecordsOut,
		SinkConfirmed: lt.SinkConfirmed,
		RunnerTaskID:  localID,
		Stopped:       lt.Stopped,
		StopStep:      lt.StopStep,
		Phases:        hubclient.Phases(lt.Phases),
	}
	for _, op := range lt.Ops {
		res.Ops = append(res.Ops, hubclient.OpStat(op))
	}
	for _, v := range lt.Verified {
		vr := hubclient.VerifyReport{
			Step: v.Step, In: v.In, Passed: v.Passed,
			Rejected: v.Rejected, Overflow: v.Overflow,
		}
		for _, r := range v.Reasons {
			vr.Reasons = append(vr.Reasons, hubclient.VerifyReasonCount{
				VerifyReason: hubclient.VerifyReason{Path: r.Path, Rule: r.Rule},
				Count:        r.Count,
			})
		}
		res.Verified = append(res.Verified, vr)
	}
	return res
}

// report delivers a terminal state with retries — losing the race to a
// re-dispatch (ErrLeaseLost) is expected and final.
func (l *Loop) report(taskID string, fn func(context.Context) error) {
	for attempt := range 5 {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err := fn(ctx)
		cancel()
		if err == nil || errors.Is(err, hubclient.ErrLeaseLost) {
			if errors.Is(err, hubclient.ErrLeaseLost) {
				slog.Warn("result discarded, the lease had been re-dispatched",
					"event", "task.result_discarded", "task", taskID)
			}
			return
		}
		l.errs.Add(1)
		slog.Warn("reporting a terminal state failed, retrying",
			"event", "task.report_retry", "task", taskID, "attempt", attempt+1, "error", err.Error())
		time.Sleep(time.Second << attempt)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
