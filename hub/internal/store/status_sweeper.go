package store

import (
	"context"
	"log/slog"
	"time"
)

// SweepStatus prunes caller-facing execution status on an interval (ADR-0042
// §3c).
//
// It is deliberately unsynchronised across replicas: unlike the scheduler,
// which must elect exactly one worker per tick because firing a flow twice is
// a duplicated side effect (ADR-0012), this only DELETES rows that are already
// past their grace or their TTL. Two replicas doing that concurrently is
// wasted work, not a correctness problem, and the advisory-lock machinery
// would cost more than it saves.
//
// It runs until ctx ends.
func (s *Store) SweepStatus(ctx context.Context, interval, grace time.Duration, log *slog.Logger) {
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	if log == nil {
		log = slog.Default()
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// A fresh bound per pass, and NOT ctx: a sweep that outlives
			// shutdown would hold a connection open past the point the process
			// is trying to exit, and a pruning pass has nothing worth waiting
			// for.
			pass, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			n, err := s.SweepExecutionStatus(pass, grace)
			// Task grants (ADR-0055 §4) prune on the SAME pass, for the same
			// reasons: both tables hold short-lived, caller-facing rows that
			// are dead on a timestamp, and deleting an already-dead row twice
			// concurrently is wasted work rather than a correctness problem. A
			// second ticker would be a second thing to configure and forget.
			grants, gerr := s.SweepTaskGrants(pass, grace)
			// Execution intents (ADR-0055 §3) prune here too. They are dead on
			// a timestamp like the other two, and there is one per non-queue
			// execution that needs secrets — real volume. The grace is what
			// keeps a spent intent readable for a while after the fact: the
			// first question asked about a suspected runner is "what did it
			// claim to be executing", and a row already deleted cannot say.
			intents, ierr := s.SweepExecutionIntents(pass, grace)
			cancel()
			switch {
			case err != nil:
				// Nothing is lost by a failed pass — the rows are still there
				// and the next tick tries again — so this is a warning rather
				// than anything louder.
				log.Warn("execution status sweep failed",
					"event", "hub.status_sweep.failed", "error", err)
			case n > 0:
				log.Info("execution status swept", "event", "hub.status_sweep.done", "rows", n)
			}
			switch {
			case gerr != nil:
				log.Warn("task grant sweep failed",
					"event", "hub.grant_sweep.failed", "error", gerr)
			case grants > 0:
				log.Info("task grants swept", "event", "hub.grant_sweep.done", "rows", grants)
			}
			switch {
			case ierr != nil:
				log.Warn("execution intent sweep failed",
					"event", "hub.intent_sweep.failed", "error", ierr)
			case intents > 0:
				log.Info("execution intents swept", "event", "hub.intent_sweep.done", "rows", intents)
			}
		}
	}
}
