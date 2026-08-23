package store

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/hub/internal/pgtest"
)

// An intent EXPIRES, and this is the only place that can prove it: the TTL is
// two minutes by construction (ADR-0055 §3) and a test must not sleep for it.
// Reaching the row directly is the honest alternative to widening the exported
// API with a duration the runner-facing handler would then be free to choose —
// "how long may this authorization live" is not a caller's decision.
func TestExecutionIntentExpires(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	ctx := t.Context()
	s, err := Open(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	tok, _, err := s.CreateRegistrationToken(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	runner, _, err := s.RegisterRunner(ctx, tok, "expiry-runner")
	if err != nil {
		t.Fatal(err)
	}

	doc := json.RawMessage(`{"name":"hooked",
	  "source":{"connector":"gen","action":"gen","config":{"records":1,"auth":{"$secret":"api-key"}}},
	  "sink":{"connector":"gen","action":"discard"}}`)
	v, err := s.DeployFlow(ctx, "hooked", doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PublishFlow(ctx, "hooked", v); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertWebhook(ctx, Webhook{Name: "h", FlowName: "hooked", Enabled: true}); err != nil {
		t.Fatal(err)
	}

	in, err := s.OpenExecutionIntent(ctx, runner, "eeeeeeee-0000-4000-8000-000000000001", "hooked")
	if err != nil {
		t.Fatal(err)
	}
	// It works while it is live, so the refusal below is the expiry and not
	// some other check quietly doing the work.
	if _, err := s.IssueGrantForIntent(ctx, in.ID, runner, []string{"api-key"}, nil); err != nil {
		t.Fatalf("a live intent was refused: %v", err)
	}

	// A second, back-dated intent: unconsumed, correctly owned, valid in every
	// other respect, and past its window.
	stale := "eeeeeeee-0000-4000-8000-000000000002"
	if _, err := s.OpenExecutionIntent(ctx, runner, stale, "hooked"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx,
		`UPDATE execution_intents SET expires_at = now() - interval '1 second' WHERE id = $1`,
		stale); err != nil {
		t.Fatal(err)
	}
	_, err = s.IssueGrantForIntent(ctx, stale, runner, []string{"api-key"}, nil)
	if !errors.Is(err, ErrIntentDenied) || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("err = %v, want ErrIntentDenied naming the expiry", err)
	}

	// The sweep takes it, so a dead authorization does not accumulate.
	if n, err := s.SweepExecutionIntents(ctx, time.Nanosecond); err != nil || n == 0 {
		t.Fatalf("sweep = %d, %v; want the expired intent removed", n, err)
	}
}
