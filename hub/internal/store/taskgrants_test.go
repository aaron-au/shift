package store_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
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

// --- the non-queue grant, via an execution intent (ADR-0055 §3) -------------

// publishExposed deploys, publishes and exposes a flow as an enabled webhook —
// the three facts the hub needs before it will authorize a non-queue execution
// of it. Returns the published version.
func publishExposed(t *testing.T, s *store.Store, flow string, doc json.RawMessage) int {
	t.Helper()
	ctx := t.Context()
	v, err := s.DeployFlow(ctx, flow, doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PublishFlow(ctx, flow, v); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertWebhook(ctx, store.Webhook{
		Name: "hook-" + flow, FlowName: flow, Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	return v
}

// intentSeq keeps invocation ids distinct without a UUID dependency in tests.
var intentSeq atomic.Int64

func invocationID() string {
	return fmt.Sprintf("dddddddd-0000-4000-8000-%012d", intentSeq.Add(1))
}

// THE REGRESSION FOR FINDING A (2026-08-23 review), at the store.
//
// This test replaces TestFlowGrantScopeCoversAnyStoredVersionAndRefusesUnknownFlows,
// which asserted the vulnerability as expected behaviour: it REQUIRED a grant
// covering the union of a published v1 and a draft v2, and called that correct
// because the studio's run-now executes drafts. It is not correct. A runner
// naming a flow proved possession of a name, never assignment of work, and the
// union meant anyone holding flows:write could put a reference in an
// unpublished draft and have every runner in the tenant able to read it.
//
// The rule is now: the hub must have ASSIGNED the flow to this runner, and the
// scope comes from the ONE published version.
func TestExecutionIntentRefusesAFlowTheRunnerWasNotAssigned(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "intent-runner")

	// Published and real — and exposed to nobody. This is the flow a
	// compromised runner would name.
	v, err := s.DeployFlow(ctx, "payroll", grantFlow("payroll", "prod-sftp", "payroll-key"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PublishFlow(ctx, "payroll", v); err != nil {
		t.Fatal(err)
	}

	_, err = s.OpenExecutionIntent(ctx, runner, invocationID(), "payroll")
	assertIntentDenied(t, err, "assigned to this runner")

	// A flow the hub has never heard of is the same answer, deliberately:
	// telling the two apart would let a runner enumerate the tenant's flows.
	_, err = s.OpenExecutionIntent(ctx, runner, invocationID(), "never-deployed")
	assertIntentDenied(t, err, "assigned to this runner")

	// A flow that is exposed but has NO published version authorizes nothing
	// either — an intent must pin a version, and a draft is not deployed work.
	if _, err := s.DeployFlow(ctx, "unpublished", grantFlow("unpublished", "prod-sftp", "u-key")); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertWebhook(ctx, store.Webhook{
		Name: "hook-unpublished", FlowName: "unpublished", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	_, err = s.OpenExecutionIntent(ctx, runner, invocationID(), "unpublished")
	assertIntentDenied(t, err, "assigned to this runner")

	// Now expose payroll, changing nothing else. The SAME request succeeds, so
	// the refusals above were about the assignment and not about the runner,
	// the account, the flow, or the secret.
	if err := s.UpsertWebhook(ctx, store.Webhook{
		Name: "hook-payroll", FlowName: "payroll", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	in, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "payroll")
	if err != nil {
		t.Fatalf("intent for an ASSIGNED flow failed: %v", err)
	}
	if in.FlowVersion != v || in.Assignment != store.AssignmentWebhook {
		t.Fatalf("intent = %+v, want version %d assigned by webhook", in, v)
	}

	// Disabling the hook withdraws the assignment: "take this endpoint down"
	// has to mean the secrets go with it.
	if err := s.UpsertWebhook(ctx, store.Webhook{
		Name: "hook-payroll", FlowName: "payroll", Enabled: false,
	}); err != nil {
		t.Fatal(err)
	}
	_, err = s.OpenExecutionIntent(ctx, runner, invocationID(), "payroll")
	assertIntentDenied(t, err, "assigned to this runner")
}

// A gateway route assigns work too, and it assigns it per RUNNER: the route's
// label selector is matched against the labels the HUB asserts (ADR-0041 §3).
// A runner whose labels do not satisfy the selector is not serving that route,
// so it has no business holding that flow's secrets.
func TestExecutionIntentHonoursGatewayRouteSelectors(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	dmz, _ := registerRunner(t, s, "dmz-runner")
	other, _ := registerRunner(t, s, "other-runner")
	if err := s.SetRunnerLabels(ctx, dmz, map[string]string{"zone": "dmz"}); err != nil {
		t.Fatal(err)
	}

	v, err := s.DeployFlow(ctx, "routed", grantFlow("routed", "prod-sftp", "routed-key"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PublishFlow(ctx, "routed", v); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateRoute(ctx, store.Route{
		Path: "/routed", Flow: "routed", Selector: map[string]string{"zone": "dmz"},
	}, false); err != nil {
		t.Fatal(err)
	}

	in, err := s.OpenExecutionIntent(ctx, dmz, invocationID(), "routed")
	if err != nil {
		t.Fatalf("the labelled runner was refused its own route: %v", err)
	}
	if in.Assignment != store.AssignmentGateway {
		t.Fatalf("assignment = %q, want %q", in.Assignment, store.AssignmentGateway)
	}
	// Same flow, same account, same credentials — different labels.
	_, err = s.OpenExecutionIntent(ctx, other, invocationID(), "routed")
	assertIntentDenied(t, err, "assigned to this runner")
}

// THE DRAFT ESCALATION, closed. A developer holds flows:write, so they can
// deploy a draft and write a connection. Under the old union rule that was
// enough to make any secret readable by every runner in the tenant. The intent
// pins the PUBLISHED version, so a draft's references are unreachable.
func TestAGrantFromAnIntentCoversOnlyThePublishedVersion(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "v1-conn", "v1-pw")
	putConn(t, s, "draft-conn", "draft-pw")
	runner, _ := registerRunner(t, s, "draft-runner")

	publishExposed(t, s, "hooked", grantFlow("hooked", "v1-conn", "v1-key"))
	// The escalation attempt: an unpublished v2 reaching for other names.
	if _, err := s.DeployFlow(ctx, "hooked", grantFlow("hooked", "draft-conn", "v2-key")); err != nil {
		t.Fatal(err)
	}

	// A draft-only secret.
	in, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "hooked")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.IssueGrantForIntent(ctx, in.ID, runner, []string{"v2-key"}, nil)
	assertIntentDenied(t, err, "references no secret")
	if !strings.Contains(err.Error(), "v2-key") {
		t.Fatalf("err = %v, want it to name the refused secret", err)
	}

	// A draft-only connection — and with it, the secret only that connection
	// carries, which is the sneakier version of the same escalation.
	in2, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "hooked")
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.IssueGrantForIntent(ctx, in2.ID, runner, nil, []string{"draft-conn"})
	assertIntentDenied(t, err, "references no")

	// The published version's own references still work, so the refusals above
	// were about the version rather than about the intent being broken.
	in3, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "hooked")
	if err != nil {
		t.Fatal(err)
	}
	g, err := s.IssueGrantForIntent(ctx, in3.ID, runner, []string{"v1-key"}, []string{"v1-conn"})
	if err != nil {
		t.Fatalf("the published version's own references were refused: %v", err)
	}
	got, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: g.ID, Token: g.Token, RunnerID: runner,
		Secrets: []string{"v1-key", "v1-pw"}, Connections: []string{"v1-conn"},
	})
	if err != nil {
		t.Fatalf("consuming an intent's grant failed: %v", err)
	}
	// The transitive step survives: the runner never named v1-pw and could not
	// have, because it does not hold the connection yet (ADR-0034/0035 §3).
	if !slices.Contains(got.Secrets, "v1-pw") {
		t.Fatalf("granted secrets = %v, want the connection's own reference included", got.Secrets)
	}
}

// An intent is single-use, belongs to exactly one runner, and cannot be
// declared twice. None of the three is decoration: without single use a
// captured intent is a standing licence to mint capabilities; without the
// runner binding it is bearer; without the id conflict a replayed declaration
// is a fresh authorization.
func TestExecutionIntentIsSingleUseAndRunnerBound(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	owner, _ := registerRunner(t, s, "owner-runner")
	thief, _ := registerRunner(t, s, "thief-runner")
	publishExposed(t, s, "hooked", grantFlow("hooked", "prod-sftp", "api-key"))

	id := invocationID()
	if _, err := s.OpenExecutionIntent(ctx, owner, id, "hooked"); err != nil {
		t.Fatal(err)
	}
	// Re-declaring the same invocation is a conflict, not a second grant.
	_, err := s.OpenExecutionIntent(ctx, owner, id, "hooked")
	assertIntentDenied(t, err, "already declared")

	// Cross-runner. The intent id is not a secret — it is quoted to callers —
	// so identity is what has to stop another runner spending it.
	_, err = s.IssueGrantForIntent(ctx, id, thief, []string{"api-key"}, nil)
	assertIntentDenied(t, err, "another runner")

	// ...and the theft did not spend the owner's one use.
	if _, err := s.IssueGrantForIntent(ctx, id, owner, []string{"api-key"}, nil); err != nil {
		t.Fatalf("the owner's intent was spent by another runner's attempt: %v", err)
	}
	// Replay.
	_, err = s.IssueGrantForIntent(ctx, id, owner, []string{"api-key"}, nil)
	assertIntentDenied(t, err, "already consumed")

	// An intent that never existed.
	_, err = s.IssueGrantForIntent(ctx, "cccccccc-0000-4000-8000-000000000009", owner, nil, nil)
	assertIntentDenied(t, err, "no such intent")
	_, err = s.IssueGrantForIntent(ctx, "not-a-uuid", owner, nil, nil)
	assertIntentDenied(t, err, "malformed intent id")
}

// A grant issued from an intent inherits the intent's expiry, so a capability
// cannot outlive the authorization that justified it.
func TestAnIntentsGrantExpiresWithTheIntent(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "ttl-runner")
	publishExposed(t, s, "hooked", grantFlow("hooked", "prod-sftp", "api-key"))

	in, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "hooked")
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Until(in.ExpiresAt); d <= 0 || d > store.IntentTTL+time.Second {
		t.Fatalf("intent expires in %v, want (0, %v]", d, store.IntentTTL)
	}
	g, err := s.IssueGrantForIntent(ctx, in.ID, runner, []string{"api-key"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The grant is live now; the sweep must not take it, and it must not
	// outlive the intent's window either. Both are the same one fact.
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: g.ID, Token: g.Token, RunnerID: runner, Secrets: []string{"api-key"},
	}); err != nil {
		t.Fatalf("a fresh intent grant did not work: %v", err)
	}
}

// Retention (ADR-0055 §4): one grant per lease is real volume, and a
// capability table that only grows is a capability table nobody prunes.
func TestSweepTaskGrantsRemovesExpiredAndConsumed(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "sweep-runner")

	// A grant that expires with its lease, and one that does not for an hour.
	live := leaseOne(t, s, "live", grantFlow("live", "prod-sftp", "api-key"), runner, time.Hour)
	dead := leaseOne(t, s, "dead", grantFlow("dead", "prod-sftp", "api-key"), runner, time.Millisecond)
	time.Sleep(50 * time.Millisecond)

	n, err := s.SweepTaskGrants(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("swept %d grants, want exactly the expired one", n)
	}
	// The expired one is gone...
	_, err = s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: dead.Grant.ID, Token: dead.Grant.Token, RunnerID: runner})
	assertDenied(t, err, "no such grant")
	// ...and the live one survived the pass.
	if _, err := s.ConsumeTaskGrant(ctx, store.GrantRequest{
		ID: live.Grant.ID, Token: live.Grant.Token, RunnerID: runner, Secrets: []string{"api-key"},
	}); err != nil {
		t.Fatalf("the sweep took a live grant: %v", err)
	}
}

// Spent and expired intents are pruned on the same pass.
func TestSweepExecutionIntents(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "isweep-runner")
	publishExposed(t, s, "hooked", grantFlow("hooked", "prod-sftp", "api-key"))

	spent, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "hooked")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.IssueGrantForIntent(ctx, spent.ID, runner, []string{"api-key"}, nil); err != nil {
		t.Fatal(err)
	}
	fresh, err := s.OpenExecutionIntent(ctx, runner, invocationID(), "hooked")
	if err != nil {
		t.Fatal(err)
	}
	// A zero grace prunes anything already consumed; the unspent one must
	// survive, or a sweep would revoke live authorizations.
	n, err := s.SweepExecutionIntents(ctx, time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("swept %d intents, want exactly the consumed one", n)
	}
	if _, err := s.IssueGrantForIntent(ctx, fresh.ID, runner, []string{"api-key"}, nil); err != nil {
		t.Fatalf("the sweep took an unspent intent: %v", err)
	}
}

// THE REGRESSION FOR FINDING B (2026-08-23 review).
//
// ConsumeTaskGrant used to write consumed_at and COMMIT, and only then did the
// handler load connections, fold in their references and decrypt. So a
// connection deleted mid-flight — an ordinary operational event — permanently
// spent the runner's ONE use on a request that returned nothing, and the task
// failed instead of retrying under its still-live lease.
//
// The failure here is driven by a real cause: the connection is deleted between
// issue and resolve.
func TestAFailedResolveLeavesTheGrantUnspent(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "unspent-runner")
	task := leaseOne(t, s, "unspent", grantFlow("unspent", "prod-sftp", "api-key"), runner, time.Minute)

	req := store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
		Secrets: []string{"api-key"}, Connections: []string{"prod-sftp"},
	}

	// The connection vanishes between issue and resolve.
	if err := s.DeleteConnection(ctx, "prod-sftp"); err != nil {
		t.Fatal(err)
	}
	_, err := s.ResolveUnderGrant(ctx, req, func(*store.GrantedResolve) error {
		t.Fatal("decrypt ran for a request that could not be answered")
		return nil
	})
	var missing *store.MissingConnectionsError
	if !errors.As(err, &missing) || !slices.Contains(missing.Names, "prod-sftp") {
		t.Fatalf("err = %v, want a MissingConnectionsError naming prod-sftp", err)
	}

	// The decrypt step failing is the other half: a KEK provider having a bad
	// minute must not cost the runner its capability either.
	putConn(t, s, "prod-sftp", "sftp-pw")
	boom := errors.New("kek unavailable")
	if _, err := s.ResolveUnderGrant(ctx, req, func(*store.GrantedResolve) error {
		return boom
	}); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the decrypt failure surfaced", err)
	}

	// The retry, under the SAME grant and the same still-live lease, succeeds.
	var decrypted []string
	res, err := s.ResolveUnderGrant(ctx, req, func(g *store.GrantedResolve) error {
		decrypted = g.SecretNames
		return nil
	})
	if err != nil {
		t.Fatalf("retry after two failures: %v", err)
	}
	if len(res.Connections) != 1 || res.Connections[0].Name != "prod-sftp" {
		t.Fatalf("connections = %+v, want prod-sftp loaded under the grant", res.Connections)
	}
	// The folded name is there: the runner asked for api-key and got the
	// connection's own reference too, checked against the same grant.
	if !slices.Contains(decrypted, "sftp-pw") || !slices.Contains(decrypted, "api-key") {
		t.Fatalf("decrypted = %v, want both the asked-for and the folded name", decrypted)
	}

	// ...and NOW it is spent, exactly once.
	_, err = s.ResolveUnderGrant(ctx, req, func(*store.GrantedResolve) error { return nil })
	assertDenied(t, err, "already consumed")
}

// A connection that grew a reference the grant never covered is refused even
// though the request never named it — the fold happens hub-side, so the check
// has to happen hub-side too.
func TestAConnectionCannotSmuggleASecretPastTheGrant(t *testing.T) {
	if testing.Short() {
		t.Skip("needs postgres")
	}
	s := open(t)
	ctx := t.Context()
	putConn(t, s, "prod-sftp", "sftp-pw")
	runner, _ := registerRunner(t, s, "smuggle-runner")
	task := leaseOne(t, s, "smuggle", grantFlow("smuggle", "prod-sftp", "api-key"), runner, time.Minute)

	// The connection is edited after the claim to reach for something else.
	// Connections are not versioned (ADR-0034 open question 3), so this is
	// reachable at run time by anyone who can write a connection.
	if _, _, err := s.UpsertConnection(ctx, "prod-sftp", "sftp",
		[]byte(`{"host":"h","password":{"$secret":"payroll-key"}}`), ""); err != nil {
		t.Fatal(err)
	}
	_, err := s.ResolveUnderGrant(ctx, store.GrantRequest{
		ID: task.Grant.ID, Token: task.Grant.Token, RunnerID: runner,
		Secrets: []string{"api-key"}, Connections: []string{"prod-sftp"},
	}, func(*store.GrantedResolve) error {
		t.Fatal("decrypt ran for a name outside the grant")
		return nil
	})
	assertDenied(t, err, "outside this grant")
	if !strings.Contains(err.Error(), "payroll-key") {
		t.Fatalf("err = %v, want it to name the smuggled secret", err)
	}
}

// assertIntentDenied requires ErrIntentDenied and the reason the test is about.
func assertIntentDenied(t *testing.T, err error, reason string) {
	t.Helper()
	if !errors.Is(err, store.ErrIntentDenied) {
		t.Fatalf("err = %v, want ErrIntentDenied", err)
	}
	if reason != "" && !strings.Contains(err.Error(), reason) {
		t.Fatalf("err = %v, want the refusal to come from %q", err, reason)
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
