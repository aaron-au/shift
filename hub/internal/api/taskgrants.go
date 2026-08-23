package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/aaron-au/shift/hub/internal/store"
	"github.com/aaron-au/shift/pkg/flowdoc"
)

// Task grants: a runner may decrypt only the secrets its work references
// (ADR-0055).
//
// The three resolve routes — secrets, connections and task-config — used to be
// wrapped in a.runner(...) and nothing more. The names were caller-supplied
// and returned as plaintext, bound to the account and to nothing else: not to
// a task, not to a lease, not to the references in the work the hub actually
// handed this runner. A stolen runner credential read the whole tenant.
//
// Now each one requires a capability the hub itself issued, alongside the
// lease that justifies it, naming exactly what that task can reach.

// taskGrantHeader carries `<id>.<token>`.
//
// A header rather than a body field so all three routes — which have three
// different request shapes — present the capability identically, and so it is
// impossible to write a resolve request that forgets it in one shape and
// remembers it in another.
const taskGrantHeader = "X-Shift-Task-Grant"

// nonQueueGrantTTL bounds a grant issued for a webhook / direct / synchronous
// execution (ADR-0055 §3). There is no lease to expire with, so it gets a
// short life of its own: long enough for the runner to turn round one resolve
// call, far too short to be worth stealing.
const nonQueueGrantTTL = 2 * time.Minute

// errGrantRequired is what a resolve request without a grant is told. It names
// the header, because the only caller that can hit it is a runner older than
// ADR-0055 and its operator needs to know the fix is an upgrade.
var errGrantRequired = errors.New(
	"secret resolution requires a task grant; present " + taskGrantHeader + " (ADR-0055)")

// parseTaskGrant splits the header into its id and token halves.
//
// SplitN on the FIRST dot: the id is a UUID, which contains none, and the
// token is hex, which contains none either — but splitting on the last dot
// would silently accept a token containing one, and a parser that accepts more
// shapes than it should is how a malformed credential becomes a valid one.
func parseTaskGrant(r *http.Request) (id, token string, ok bool) {
	raw := strings.TrimSpace(r.Header.Get(taskGrantHeader))
	if raw == "" {
		return "", "", false
	}
	id, token, found := strings.Cut(raw, ".")
	if !found || id == "" || token == "" {
		return "", "", false
	}
	return id, token, true
}

// consumeGrant verifies the presented grant against live state and marks it
// consumed, returning what it authorized.
//
// Single use, by design (ADR-0055 §2): the runner resolves exactly once per
// attempt, so a second call against the same grant is a bug or a replay and
// both should be loud. Every outcome is audited — the successful ones because
// a decryption happened, the refusals because a refusal is the interesting
// event.
func (a *api) consumeGrant(w http.ResponseWriter, r *http.Request, secrets, connections []string) (store.GrantedNames, bool) {
	id, token, ok := parseTaskGrant(r)
	if !ok {
		_ = a.st.Audit(r.Context(), actor(r), "task_grant.denied", "", map[string]any{
			"reason": "no grant presented",
		})
		writeErrCode(w, http.StatusForbidden, "task_grant_required", errGrantRequired)
		return store.GrantedNames{}, false
	}
	granted, err := a.st.ConsumeTaskGrant(r.Context(), store.GrantRequest{
		ID: id, Token: token, RunnerID: runnerID(r),
		Secrets: secrets, Connections: connections,
	})
	if errors.Is(err, store.ErrGrantDenied) {
		// The reason is recorded, not returned. Telling the caller which check
		// failed hands them an oracle — "wrong runner" versus "already
		// consumed" versus "no such grant" maps out the table one request at a
		// time. It carries names and states only; a grant never holds a value.
		_ = a.st.Audit(r.Context(), actor(r), "task_grant.denied", id, map[string]any{
			"reason": strings.TrimPrefix(err.Error(), store.ErrGrantDenied.Error()+": "),
		})
		writeErrCode(w, http.StatusForbidden, "task_grant_denied", errGrantDenied)
		return store.GrantedNames{}, false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("task grant verification failed"))
		return store.GrantedNames{}, false
	}
	_ = a.st.Audit(r.Context(), actor(r), "task_grant.consume", id, map[string]any{
		"task": granted.TaskID, "flow": granted.FlowName,
		"secrets": secrets, "connections": connections,
	})
	return granted, true
}

// errGrantDenied is the single message every failed grant check returns —
// deliberately uninformative, for the same reason errUnauthorized is.
var errGrantDenied = errors.New("task grant denied")

// issueTaskGrant is the non-queue capability endpoint (ADR-0055 §3).
//
// Webhook, direct and synchronous executions never enter the hub queue
// (ADR-0016), so they have no lease to hang a grant on. They get one issued
// against a flow document the hub ALREADY HOLDS under the requested name — the
// hub owns the secrets, so the hub decides what a run of that flow may reach.
//
// This costs one real capability and closes a real hole. A document submitted
// straight to a runner's control API referencing a secret that no stored
// version of that flow references now fails with an error naming the missing
// reference. That is correct: accepting the runner's word for what its
// document mentions would make the runner's control API a secret-exfiltration
// API, which is exactly what it must not be.
func (a *api) issueTaskGrant(w http.ResponseWriter, r *http.Request) {
	var req struct {
		FlowName    string   `json:"flow_name"`
		SecretNames []string `json:"secret_names"`
		Connections []string `json:"connection_names"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !flowdoc.NamePattern.MatchString(req.FlowName) {
		writeErr(w, http.StatusUnprocessableEntity,
			fmt.Errorf("flow_name must match %s", flowdoc.NamePattern))
		return
	}
	if len(req.SecretNames) > 100 || len(req.Connections) > 100 {
		writeErr(w, http.StatusBadRequest,
			errors.New("secret_names and connection_names are limited to 100 each"))
		return
	}

	secrets, connections, err := a.st.FlowGrantScope(r.Context(), req.FlowName)
	if errors.Is(err, store.ErrNotFound) {
		// 404, not 403: "this hub holds no flow by that name" is not a
		// permission question, and an operator running a document the hub has
		// never seen needs to be told that rather than shown a denial.
		writeErrCode(w, http.StatusNotFound, "flow_unknown",
			fmt.Errorf("no stored flow named %q", req.FlowName))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("task grant issue failed"))
		return
	}
	if extra := notReferenced(req.SecretNames, secrets); len(extra) > 0 {
		a.auditGrantRefusal(r, req.FlowName, "secret", extra)
		writeErrCode(w, http.StatusForbidden, "reference_not_in_flow",
			fmt.Errorf("no stored version of flow %q references secret(s): %s",
				req.FlowName, strings.Join(extra, ", ")))
		return
	}
	if extra := notReferenced(req.Connections, connections); len(extra) > 0 {
		a.auditGrantRefusal(r, req.FlowName, "connection", extra)
		writeErrCode(w, http.StatusForbidden, "reference_not_in_flow",
			fmt.Errorf("no stored version of flow %q references connection(s): %s",
				req.FlowName, strings.Join(extra, ", ")))
		return
	}

	// The grant is narrowed to what was ASKED for, not widened to everything
	// the flow could reach. The request is the runner saying what this
	// execution needs; the flow is the ceiling, not the floor.
	//
	// The ONE addition is the transitive step: the secrets inside the
	// requested connections. A runner cannot name those until it has the
	// connections, and making it ask again is the round trip the task-config
	// route exists to remove (ADR-0035 §3). They are inside the flow's ceiling
	// by construction — FlowGrantScope walked the same connections above.
	inner, err := a.st.ConnectionSecretRefs(r.Context(), req.Connections)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("task grant issue failed"))
		return
	}
	grant, err := a.st.IssueTaskGrant(r.Context(), store.GrantScope{
		RunnerID:    runnerID(r),
		FlowName:    req.FlowName,
		Secrets:     union(req.SecretNames, inner),
		Connections: req.Connections,
	}, nonQueueGrantTTL)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("task grant issue failed"))
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "task_grant.issue", grant.ID, map[string]any{
		"flow": req.FlowName, "trigger": "direct",
		"secrets": req.SecretNames, "connections": req.Connections,
	})
	writeJSON(w, http.StatusCreated, grant)
}

func (a *api) auditGrantRefusal(r *http.Request, flow, kind string, names []string) {
	_ = a.st.Audit(r.Context(), actor(r), "task_grant.denied", flow, map[string]any{
		"reason": "reference not in any stored version of the flow",
		"kind":   kind, "names": names,
	})
}

// union merges two name lists, dropping duplicates and preserving order.
func union(a, b []string) []string {
	seen := make(map[string]bool, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, n := range append(append([]string{}, a...), b...) {
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

// notReferenced returns the requested names the flow does not reference.
func notReferenced(want, have []string) []string {
	if len(want) == 0 {
		return nil
	}
	ok := make(map[string]bool, len(have))
	for _, n := range have {
		ok[n] = true
	}
	var extra []string
	for _, n := range want {
		if !ok[n] {
			extra = append(extra, n)
		}
	}
	return extra
}
