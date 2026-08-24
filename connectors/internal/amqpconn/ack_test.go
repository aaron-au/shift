package amqpconn

// When a consumed message is acknowledged decides what a failure costs.
//
// An ack is a deletion. This source used to ack each message as its record
// entered the batch, so a sink failure, a task timeout or a killed runner
// destroyed messages that were never delivered anywhere — at-most-once, on a
// platform whose contract is at-least-once (ADR-0002), and silent, because the
// flow reported only the error it already had.
//
// These cases pin the two halves: a clean run acknowledges, and anything else
// does not.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
)

// queueOf builds n deliveries with tags 1..n.
func queueOf(n int) []delivery {
	ds := make([]delivery, 0, n)
	for i := 1; i <= n; i++ {
		ds = append(ds, delivery{Body: fmt.Appendf(nil, `{"n":%d}`, i), DeliveryTag: uint64(i)}) //nolint:gosec // G115: loop bound is small and positive
	}
	return ds
}

// TestAFailedRunDoesNotAcknowledgeItsMessages is the bug this design fixes.
// The runner tears down a failing run by cancelling the Pull stream's context;
// the messages must survive it.
func TestAFailedRunDoesNotAcknowledgeItsMessages(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(3)}
	s := openConsume(t, fc, `{"host":"broker","queue":"q"}`)

	ctx, cancel := context.WithCancel(context.Background())
	if _, err := s.Next(ctx); err != nil {
		t.Fatalf("next: %v", err)
	}
	// The pipeline fails downstream: the runner cancels the stream.
	cancel()
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if len(fc.acked) != 0 {
		t.Fatalf("acked %v after a torn-down run; those messages are deleted and "+
			"were never delivered anywhere", fc.acked)
	}
	if !fc.closed {
		t.Error("the channel was not closed; unacknowledged messages are only " +
			"redelivered once the connection goes")
	}
}

// A run that stops part-way without an error — the source never reached its
// own end — is also not a delivery.
func TestAnIncompleteRunDoesNotAcknowledgeItsMessages(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(600)}
	s := openConsume(t, fc, `{"host":"broker","queue":"q","prefetch":10}`)

	if _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("next: %v", err)
	}
	// Close without draining: the caller gave up, or the task was cancelled
	// between batches.
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(fc.acked) != 0 {
		t.Fatalf("acked %v after an incomplete run", fc.acked)
	}
}

func TestACleanRunAcknowledgesEverythingItRead(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(5)}
	s := openConsume(t, fc, `{"host":"broker","queue":"q","prefetch":2}`)

	recs := drain(t, s)
	if len(recs) != 5 {
		t.Fatalf("consumed %d records, want 5", len(recs))
	}
	if len(fc.acked) != 0 {
		t.Fatalf("acked %v before the run ended", fc.acked)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(fc.acked) != 5 {
		t.Fatalf("acked %v, want all five", fc.acked)
	}
	for i, tag := range fc.acked {
		if tag != uint64(i+1) { //nolint:gosec // G115: index of a five-element slice
			t.Fatalf("acked out of order: %v", fc.acked)
		}
	}
}

// on-read is the old behaviour, kept for a caller who prefers throughput to
// the guarantee. It must still be reachable — and must still be a deliberate
// choice, which is what the refusal below is for.
func TestOnReadAcknowledgesImmediately(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(3)}
	s := openConsume(t, fc, `{"host":"broker","queue":"q","ack_mode":"on-read"}`)

	if _, err := s.Next(t.Context()); err != nil {
		t.Fatalf("next: %v", err)
	}
	if len(fc.acked) != 3 {
		t.Fatalf("acked = %v, want all three at read time under on-read", fc.acked)
	}
}

func TestAnUnknownAckModeIsRefused(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(1)}
	s := &consumeSource{dial: func(context.Context, *Config) (consumeChannel, error) { return fc, nil }}
	//nolint:misspell // the typo IS the input: the assertion is that a misspelled ack_mode is rejected
	err := s.Open(context.Background(), []byte(`{"host":"broker","queue":"q","ack_mode":"on-recieve"}`))
	if err == nil {
		t.Fatal("a misspelled ack_mode was accepted; whichever policy it fell " +
			"back to, the choice was made by a typo")
	}
}

// The held acks are bounded: a queue larger than the bound is drained over
// several runs rather than pinning unbounded unacknowledged state in the
// broker. The run that stops for the bound is a CLEAN one, so it acknowledges.
func TestHeldAcksAreBoundedAndTheRunStillCompletes(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(50)}
	s := openConsume(t, fc, `{"host":"broker","queue":"q","prefetch":4,"max_unacked":8}`)

	recs := drain(t, s)
	if len(recs) != 8 {
		t.Fatalf("consumed %d records, want to stop at the 8-message bound", len(recs))
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(fc.acked) != 8 {
		t.Fatalf("acked %d, want the 8 that were delivered", len(fc.acked))
	}
	// The rest is the next run's work, still on the broker.
	if fc.idx != 8 {
		t.Errorf("read %d messages from the broker, want 8", fc.idx)
	}
}

// A broker error mid-run leaves everything unacknowledged: the run did not
// end, it broke.
func TestABrokenRunDoesNotAcknowledge(t *testing.T) {
	fc := &fakeConsume{deliveries: queueOf(3)}
	s := openConsume(t, fc, `{"host":"broker","queue":"q","prefetch":1}`)

	if _, err := s.Next(context.Background()); err != nil {
		t.Fatalf("next: %v", err)
	}
	fc.getErr = errors.New("connection reset")
	if _, err := s.Next(context.Background()); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("next after a broker error = %v, want the error", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(fc.acked) != 0 {
		t.Fatalf("acked %v after a broker failure", fc.acked)
	}
}
