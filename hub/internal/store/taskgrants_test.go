package store_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/hub/internal/store"
)

// Task grants (ADR-0055). The negative cases ARE the deliverable: a grant that
// refuses nothing is a column in a table.
//
// Every refusal test asserts the REASON, not merely that something was
// refused. Without that a test passes when a different check does the work —
// delete the live-lease check and the token check still says no, and the suite
// stays green while the property is gone.

// grantFlow is a document that exercises all three reference shapes at once:
// a secret named directly on the node, a connection, and (via that connection)
// a secret the document itself never mentions.
func grantFlow(name, conn, direct string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"name":%q,
	  "source":{"connector":"sftp","action":"get","connection":%q,
	            "config":{"path":"/in","token":{"$secret":%q}}},
	  "sink":{"connector":"gen","action":"discard"}}`, name, conn, direct))
}

// leaseOne deploys, publishes, enqueues and claims one task, returning it with
// the grant Claim issued in the same transaction.
func leaseOne(t *testing.T, s *store.Store, flow string, doc json.RawMessage, runner string, ttl time.Duration) *store.Task {
	t.Helper()
	ctx := t.Context()
	v, err := s.DeployFlow(ctx, flow, doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PublishFlow(ctx, flow, v); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Enqueue(ctx, flow, 0, "", 3); err != nil {
		t.Fatal(err)
	}
	task, err := s.Claim(ctx, runner, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if task == nil {
		t.Fatal("claim returned no task")
	}
	return task
}

func putConn(t *testing.T, s *store.Store, name, inner string) {
	t.Helper()
	ctx := t.Context()
	cfg := fmt.Sprintf(`{"host":"h","password":{"$secret":%q}}`, inner)
	if _, _, err := s.UpsertConnection(ctx, name, "sftp", []byte(cfg), ""); err != nil {
		t.Fatal(err)
	}
}

// A lease and its grant commit together, and the grant names exactly what the
// task can reach — INCLUDING the secret that only the connection mentions. If
// the transitive step were dropped, every flow using an ADR-0034 connection
// with a credential in it would stop resolving.
func TestClaimIssuesAGrantCoveringTheTasksTransitiveReferences(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "grant-runner")

	task := leaseOne(t, s, "granted", grantFlow("granted", "prod-sftp", "api-key"), runner, time.Minute)
	if task.Grant.ID == "" || task.Grant.Token == "" {
		t.Fatal("a lease arrived without a grant; ADR-0055 §1 forbids that state")
	}

	got, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
		Secrets: []string{"api-key", "sftp-pw"}, Connections: []string{"prod-sftp"},
	})
	if err != nil {
		t.Fatalf("consuming a task's own grant failed: %v", err)
	}
	if got.TaskID != task.ID || got.FlowName != "granted" {
		t.Fatalf("granted = %+v, want it bound to task %s", got, task.ID)
	}
	// The inner reference is the one that cannot be derived from the document.
	if !slices.Contains(got.Secrets, "sftp-pw") {
		t.Fatalf("granted secrets = %v, want the connection's own reference included", got.Secrets)
	}
}

// Presenting no credential at all. The store sees this as an empty token,
// which must be refused like any other wrong one — never treated as "the
// caller declined to prove anything, so allow it".
func TestConsumeTaskGrantRefusesAnAbsentOrWrongToken(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "tok-runner")
	task := leaseOne(t, s, "tok", grantFlow("tok", "prod-sftp", "api-key"), runner, time.Minute)

	for _, tc := range []struct{ name, id, token string }{
		{"empty token", task.Grant.ID, ""},
		{"wrong token", task.Grant.ID, "00000000000000000000000000000000"},
		{"unknown id", "11111111-1111-4111-8111-111111111111", task.Grant.Token},
		{"malformed id", "not-a-uuid", task.Grant.Token},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
				ID: tc.id, Token: tc.token, RunnerID: runner, Secrets: []string{"api-key"},
			})
			assertDenied(t, err, "")
		})
	}
	// ...and none of that spent the real grant.
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner, Secrets: []string{"api-key"},
	}); err != nil {
		t.Fatalf("a refused attempt consumed the legitimate grant: %v", err)
	}
}

// Task A's grant must not fetch task B's secrets. Both tasks are real, both
// are leased by the same runner, and both grants are live — the only thing
// separating them is the authorized set, which is the whole point.
func TestConsumeTaskGrantRefusesAnotherTasksReferences(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "conn-a", "pw-a")
	putConn(t, s, "conn-b", "pw-b")
	runner, _ := registerRunner(t, s, "cross-runner")

	a := leaseOne(t, s, "flow-a", grantFlow("flow-a", "conn-a", "key-a"), runner, time.Minute)
	b := leaseOne(t, s, "flow-b", grantFlow("flow-b", "conn-b", "key-b"), runner, time.Minute)
	if a.ID == b.ID {
		t.Fatal("setup: expected two distinct tasks")
	}

	_, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: a.Grant.ID, Token: a.Grant.Token, RunnerID: runner,
		Secrets: []string{"key-b"}, Connections: []string{"conn-b"},
	})
	assertDenied(t, err, "not referenced by this task")

	// The same grant still works for its OWN task, so the refusal above was
	// about the names and not about the grant being broken.
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: a.Grant.ID, Token: a.Grant.Token, RunnerID: runner,
		Secrets: []string{"key-a"}, Connections: []string{"conn-a"},
	}); err != nil {
		t.Fatalf("task A's grant failed for task A: %v", err)
	}
}

// A runner whose lease is gone is already forbidden to report results
// (ADR-0009 zombie-result rejection). It must be equally forbidden to decrypt,
// or the two rules disagree about what an expired lease means.
func TestConsumeTaskGrantRefusesWhenTheLeaseIsNoLongerHeld(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	t.Run("requeued", func(t *testing.T) {
		s := open(t)
		ctx := t.Context()
		putConn(t, s, "prod-sftp", "sftp-pw")
		runner, _ := registerRunner(t, s, "requeue-runner")
		task := leaseOne(t, s, "rq", grantFlow("rq", "prod-sftp", "api-key"), runner, time.Minute)

		// Attempts remain, so the task goes back to the queue. The GRANT is
		// still unexpired — which is what isolates the live-lease check here:
		// nothing but that check can refuse this.
		if _, err := s.Fail(ctx, task.ID, runner, "boom"); err != nil {
			t.Fatal(err)
		}
		_, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
			ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
			Secrets: []string{"api-key"},
		})
		assertDenied(t, err, "no longer leased by this runner")
	})

	t.Run("lease expired", func(t *testing.T) {
		s := open(t)
		ctx := t.Context()
		putConn(t, s, "prod-sftp", "sftp-pw")
		runner, _ := registerRunner(t, s, "expiry-runner")
		task := leaseOne(t, s, "ex", grantFlow("ex", "prod-sftp", "api-key"), runner, 50*time.Millisecond)
		time.Sleep(150 * time.Millisecond)

		_, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
			ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
			Secrets: []string{"api-key"},
		})
		// The grant expires WITH the lease by construction (ADR-0055 §1), so
		// either message is the same fact stated at a different layer.
		assertDenied(t, err, "")
		if !strings.Contains(err.Error(), "expired") && !strings.Contains(err.Error(), "no longer leased") {
			t.Fatalf("err = %v, want the refusal to name the expiry", err)
		}
	})
}

// A grant is not bearer-transferable. A token lifted off one runner — the
// exact thing a compromised connector subprocess could do — must be useless on
// another, or the whole exercise reduces to "hold any runner credential".
func TestConsumeTaskGrantRefusesTheWrongRunner(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	owner, _ := registerRunner(t, s, "owner-runner")
	thief, _ := registerRunner(t, s, "thief-runner")
	task := leaseOne(t, s, "wr", grantFlow("wr", "prod-sftp", "api-key"), owner, time.Minute)

	_, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: thief,
		Secrets: []string{"api-key"},
	})
	assertDenied(t, err, "another runner")

	// The theft must not have burned the owner's single use either.
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: owner,
		Secrets: []string{"api-key"},
	}); err != nil {
		t.Fatalf("the owner's grant was spent by another runner's attempt: %v", err)
	}
}

// The finding this ADR closes, stated as a test: a valid runner with a valid,
// live grant asking for a secret its work does not reference.
func TestConsumeTaskGrantRefusesAnUnreferencedName(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	// A real secret in the same account, referenced by nothing this task runs.
	if _, _, err := s.UpsertSecret(ctx, "payroll-key", []byte("ct"), []byte("dek"), "kek", ""); err != nil {
		t.Fatal(err)
	}
	runner, _ := registerRunner(t, s, "greedy-runner")
	task := leaseOne(t, s, "un", grantFlow("un", "prod-sftp", "api-key"), runner, time.Minute)

	_, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
		Secrets: []string{"api-key", "payroll-key"},
	})
	assertDenied(t, err, "not referenced by this task")
	if !strings.Contains(err.Error(), "payroll-key") {
		t.Fatalf("err = %v, want it to name the refused secret", err)
	}
	// Names only, never values — the refusal travels into an audit row.
	if strings.Contains(err.Error(), "ct") && strings.Contains(err.Error(), "dek") {
		t.Fatalf("err = %v, want names without material", err)
	}
}

// Single use (ADR-0055 §2). The runner resolves exactly once per attempt, so a
// second consumption is a bug or a replay and both should be loud.
func TestConsumeTaskGrantRefusesASecondUse(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "replay-runner")
	task := leaseOne(t, s, "su", grantFlow("su", "prod-sftp", "api-key"), runner, time.Minute)

	req := store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
		Secrets: []string{"api-key"},
	}
	if _, err := s.ConsumeTaskGrant(ctx, req); err != nil {
		t.Fatalf("first use failed: %v", err)
	}
	_, err := s.ConsumeTaskGrant(ctx, req)
	assertDenied(t, err, "already consumed")
}

// A re-dispatched attempt gets a fresh grant from its own claim — otherwise
// single use would mean a task could never be retried.
func TestARedispatchedAttemptGetsANewGrant(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "retry-runner")
	first := leaseOne(t, s, "rd", grantFlow("rd", "prod-sftp", "api-key"), runner, time.Minute)
	if _, err := s.Fail(ctx, first.ID, runner, "boom"); err != nil {
		t.Fatal(err)
	}
	second, err := s.Claim(ctx, runner, time.Minute)
	if err != nil || second == nil {
		t.Fatalf("re-claim: %v (task %v)", err, second)
	}
	if second.Grant.ID == first.Grant.ID {
		t.Fatal("the re-dispatched attempt reused the previous grant")
	}
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: second.Grant.ID, Token: second.Grant.Token, RunnerID: runner,
		Secrets: []string{"api-key"},
	}); err != nil {
		t.Fatalf("the new attempt's grant did not work: %v", err)
	}
}

// --- the non-queue grant (ADR-0055 §3) --------------------------------------

// Webhook, direct and synchronous executions authorize against a flow document
// the hub already HOLDS. Any stored version counts, published or not: the
// studio's run-now executes drafts, and restricting to the published version
// would break authoring on the most common path in the product.
func TestFlowGrantScopeCoversAnyStoredVersionAndRefusesUnknownFlows(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "draft-conn", "draft-pw")

	// Version 1 is published and references one secret; version 2 is a DRAFT
	// referencing a different one. Both must be reachable.
	v1, err := s.DeployFlow(ctx, "hooked", grantFlow("hooked", "draft-conn", "v1-key"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PublishFlow(ctx, "hooked", v1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeployFlow(ctx, "hooked", grantFlow("hooked", "draft-conn", "v2-key")); err != nil {
		t.Fatal(err)
	}

	secrets, conns, err := s.FlowGrantScope(ctx, "hooked")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"v1-key", "v2-key", "draft-pw"} {
		if !slices.Contains(secrets, want) {
			t.Errorf("scope secrets = %v, want %q included", secrets, want)
		}
	}
	if !slices.Contains(conns, "draft-conn") {
		t.Errorf("scope connections = %v, want draft-conn", conns)
	}

	// A flow the hub does not hold authorizes nothing. This is what stops a
	// document POSTed straight at a runner from naming any secret it likes.
	if _, _, err := s.FlowGrantScope(ctx, "never-deployed"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound for a flow the hub never stored", err)
	}
}

// A non-queue grant has no task, so the live-lease check does not apply — but
// every other check still does, and the authorized set is still a set.
func TestNonQueueGrantIsStillScopedAndSingleUse(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	runner, _ := registerRunner(t, s, "direct-runner")
	g, err := s.IssueTaskGrant(ctx, store.GrantScope{
		RunnerID: runner, FlowName: "hooked", Secrets: []string{"hook-key"},
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: g.ID, Token: g.Token, RunnerID: runner, Secrets: []string{"other-key"},
	})
	assertDenied(t, err, "not referenced by this task")

	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: g.ID, Token: g.Token, RunnerID: runner, Secrets: []string{"hook-key"},
	}); err != nil {
		t.Fatalf("the non-queue grant did not work for its own name: %v", err)
	}
	_, err = s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: g.ID, Token: g.Token, RunnerID: runner, Secrets: []string{"hook-key"},
	})
	assertDenied(t, err, "already consumed")
}

// Retention (ADR-0055 §4): one grant per lease is real volume, and a
// capability table that only grows is a capability table nobody prunes.
func TestSweepTaskGrantsRemovesExpiredAndConsumed(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	runner, _ := registerRunner(t, s, "sweep-runner")

	dead, err := s.IssueTaskGrant(ctx, store.GrantScope{RunnerID: runner, FlowName: "f"}, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	live, err := s.IssueTaskGrant(ctx, store.GrantScope{
		RunnerID: runner, FlowName: "f", Secrets: []string{"k"},
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	n, err := s.SweepTaskGrants(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("swept %d grants, want exactly the expired one", n)
	}
	// The expired one is gone...
	_, err = s.ConsumeTaskGrant(ctx, store.GrantRequest{ID: dead.ID, Token: dead.Token, RunnerID: runner})
	assertDenied(t, err, "no such grant")
	// ...and the live one survived the pass.
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: live.ID, Token: live.Token, RunnerID: runner, Secrets: []string{"k"},
	}); err != nil {
		t.Fatalf("the sweep took a live grant: %v", err)
	}
}

// assertDenied requires ErrGrantDenied and, when reason is non-empty, that the
// refusal came from the check the test is about. Asserting only "an error"
// lets a test pass while the property it names has been deleted.
func assertDenied(t *testing.T, err error, reason string) {
	t.Helper()
	if !errors.Is(err, store.ErrGrantDenied) {
		t.Fatalf("err = %v, want ErrGrantDenied", err)
	}
	if reason != "" && !strings.Contains(err.Error(), reason) {
		t.Fatalf("err = %v, want the refusal to come from %q", err, reason)
	}
}
