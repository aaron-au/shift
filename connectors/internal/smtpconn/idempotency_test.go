package smtpconn

// Hub tasks are at-LEAST-once (ADR-0002): a runner that dies mid-task has its
// lease reaped and the task re-dispatched, and the second attempt sends the
// same emails again. Sending is the side effect this platform cannot take
// back, so the header receiving systems deduplicate on — Message-ID — has to
// be the same on both attempts. It used to be random per send, which made the
// second copy indistinguishable from a new message.

import (
	"context"
	"fmt"
	"net/mail"
	"strings"
	"testing"
	"time"
)

// sendAttempt runs one attempt of a two-record task and returns the delivered
// Message-IDs in order.
func sendAttempt(t *testing.T, key string) []string {
	t.Helper()
	host, port, be := startSMTPServer(t)
	cfg := fmt.Appendf(nil,
		`{"host":%q,"port":%d,"from":"Ops <ops@example.com>","to":["alice@example.com"],`+
			`"subject":"Order $id","body_template":"Order $id is ready.",`+
			`"starttls":false,"allow_local":true,"idempotency_key":%q}`,
		host, port, key)

	s := &sendSink{}
	ctx := context.Background()
	if err := s.Open(ctx, cfg); err != nil {
		t.Fatalf("open: %v", err)
	}
	// Two batches, so the ordinal has to keep counting ACROSS Write calls —
	// the engine's batch boundaries are not stable between attempts in
	// general, but a task's record sequence is.
	for _, id := range []string{"42", "43"} {
		if err := s.Write(ctx, oneRecord(map[string]string{"id": id})); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	var ids []string
	for _, m := range be.messages() {
		parsed, err := mail.ReadMessage(strings.NewReader(string(m.data)))
		if err != nil {
			t.Fatalf("parse delivered message: %v", err)
		}
		ids = append(ids, parsed.Header.Get("Message-ID"))
	}
	return ids
}

func TestARedispatchedAttemptReusesItsMessageIDs(t *testing.T) {
	allowLocalEgress(t)
	if testing.Short() {
		t.Skip("binds a TCP port; skipped under -short")
	}
	const key = "task-9f2c:attempt-agnostic"

	first := sendAttempt(t, key)
	second := sendAttempt(t, key)

	if len(first) != 2 || len(second) != 2 {
		t.Fatalf("delivered %d then %d messages, want 2 each", len(first), len(second))
	}
	for i := range first {
		if first[i] == "" {
			t.Fatal("a message went out with no Message-ID")
		}
		if first[i] != second[i] {
			t.Errorf("message %d: %s then %s — a re-dispatched attempt looks like new mail",
				i, first[i], second[i])
		}
	}
	// Distinct messages within the run must still be distinct, or a mail
	// system deduplicating on the header would drop the second order.
	if first[0] == first[1] {
		t.Errorf("both messages share %s; a dedupe would discard one of two real emails", first[0])
	}
	// The key itself is not quoted into a header that travels to recipients,
	// bounce reports and archives.
	for _, id := range first {
		if strings.Contains(id, "task-9f2c") {
			t.Errorf("the idempotency key is embedded in %s; it is control-plane metadata", id)
		}
	}
}

// Without a key there is no task identity to be stable about, and a random id
// is correct: two unrelated runs must not collide.
func TestWithoutAnIdempotencyKeyMessageIDsAreUnique(t *testing.T) {
	s := &sendSink{cfg: config{From: "ops@example.com"}}
	first, second := s.messageID(), s.messageID()
	if first == second {
		t.Fatalf("two sends produced the same Message-ID %s with no key set", first)
	}
	if !strings.HasSuffix(first, "@example.com>") {
		t.Errorf("Message-ID = %s, want the sender's domain", first)
	}
}

func TestTheStableMessageIDIsWellFormed(t *testing.T) {
	id := stableMessageID("Ops <ops@example.com>", "task-1", 0)
	if !strings.HasPrefix(id, "<shift.") || !strings.HasSuffix(id, "@example.com>") {
		t.Fatalf("Message-ID = %s", id)
	}
	msg := buildMessage("ops@example.com", []string{"a@example.com"}, nil, "s", "b", id,
		time.Date(2026, 8, 11, 9, 0, 0, 0, time.UTC))
	parsed, err := mail.ReadMessage(strings.NewReader(string(msg)))
	if err != nil {
		t.Fatalf("a message carrying it does not parse: %v", err)
	}
	if got := parsed.Header.Get("Message-ID"); got != id {
		t.Errorf("Message-ID round-trip = %q, want %q", got, id)
	}
}
