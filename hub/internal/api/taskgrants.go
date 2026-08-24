package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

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

// errHandled means a decrypt callback has already written the response. It
// travels back out through the store call so the grant is left unspent, and
// the helper knows not to write a second status line over the first.
var errHandled = errors.New("api: response already written")

// resolveUnderGrant verifies the presented grant, loads what the request asked
// for, runs decrypt, and spends the grant LAST.
//
// The order is the fix for the 2026-08-23 review's second finding. It used to
// verify-and-consume, then do the work; a connection deleted mid-flight or a
// KEK provider having a bad minute therefore burned the runner's ONE use on a
// request that returned nothing, and the runner failed the task instead of
// retrying under its still-live lease. Now a failure anywhere before the last
// step leaves the grant unspent.
//
// Single use is unchanged (ADR-0055 §2): the conditional UPDATE inside the
// store call is the arbiter, and it re-runs every check first.
func (a *api) resolveUnderGrant(
	w http.ResponseWriter, r *http.Request,
	secrets, connections []string,
	decrypt func(*store.GrantedResolve) error,
) (*store.GrantedResolve, bool) {
	id, token, ok := parseTaskGrant(r)
	if !ok {
		_ = a.st.Audit(r.Context(), actor(r), "task_grant.denied", "", map[string]any{
			"reason": "no grant presented",
		})
		writeErrCode(w, http.StatusForbidden, "task_grant_required", errGrantRequired)
		return nil, false
	}
	res, err := a.st.ResolveUnderGrant(r.Context(), store.GrantRequest{
		ID: id, Token: token, RunnerID: runnerID(r),
		Secrets: secrets, Connections: connections,
	}, decrypt)
	switch {
	case errors.Is(err, errHandled):
		return nil, false
	case errors.Is(err, store.ErrGrantDenied):
		// The reason is recorded, not returned. Telling the caller which check
		// failed hands them an oracle — "wrong runner" versus "already
		// consumed" versus "no such grant" maps out the table one request at a
		// time. It carries names and states only; a grant never holds a value.
		_ = a.st.Audit(r.Context(), actor(r), "task_grant.denied", id, map[string]any{
			"reason": strings.TrimPrefix(err.Error(), store.ErrGrantDenied.Error()+": "),
		})
		writeErrCode(w, http.StatusForbidden, "task_grant_denied", errGrantDenied)
		return nil, false
	}
	if missing, ok := errors.AsType[*store.MissingConnectionsError](err); ok {
		// A 404 and not a refusal: the grant was good, the connection is gone.
		// The grant is still unspent, so a runner that loses a race with an
		// operator's delete can retry once the flow is fixed.
		writeErrCode(w, http.StatusNotFound, "connection_missing",
			fmt.Errorf("unknown connection(s): %s", strings.Join(missing.Names, ", ")))
		return nil, false
	}
	if bad, ok := errors.AsType[*store.ConnectionConfigError](err); ok {
		writeErr(w, http.StatusUnprocessableEntity, bad)
		return nil, false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("task grant verification failed"))
		return nil, false
	}
	_ = a.st.Audit(r.Context(), actor(r), "task_grant.consume", id, map[string]any{
		"task": res.TaskID, "flow": res.FlowName,
		"secrets": res.SecretNames, "connections": connections,
	})
	return res, true
}

// errGrantDenied is the single message every failed grant check returns —
// deliberately uninformative, for the same reason errUnauthorized is.
var errGrantDenied = errors.New("task grant denied")

// errIntentDenied is the single message every failed intent check returns.
// Uninformative on purpose: "no such flow", "not published" and "not assigned
// to you" told apart let a compromised runner enumerate the tenant's flows,
// which is the map an attacker wants before picking a target.
var errIntentDenied = errors.New(
	"no published flow of that name is assigned to this runner (ADR-0055 §3)")

// openExecutionIntent declares one non-queue execution and asks the hub to
// authorize it (ADR-0055 §3).
//
// This endpoint exists because of what the first cut got wrong. Webhook,
// gateway, direct and synchronous executions never enter the hub queue
// (ADR-0016), so they have no lease — and the original design filled that gap
// with the runner's own word: POST a flow NAME, get a grant covering the union
// of every stored version under it. That authorized any flow a runner could
// name, including flows it was never given, and it authorized DRAFTS, so
// flows:write became a route to every runner's secrets.
//
// An intent replaces the assertion with a decision. The hub answers from what
// it owns: is there a published version of this flow, and does this hub
// currently expose that flow to THIS runner — as an enabled webhook, or as a
// gateway route whose selector its hub-asserted labels satisfy? The version is
// pinned into the intent, so the grant that follows is computed from one
// document rather than a union.
func (a *api) openExecutionIntent(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID       string `json:"id"`
		FlowName string `json:"flow_name"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.ID == "" {
		writeErr(w, http.StatusUnprocessableEntity,
			errors.New("id is required: it is the invocation this intent authorizes"))
		return
	}
	if !flowdoc.NamePattern.MatchString(req.FlowName) {
		writeErr(w, http.StatusUnprocessableEntity,
			fmt.Errorf("flow_name must match %s", flowdoc.NamePattern))
		return
	}
	intent, err := a.st.OpenExecutionIntent(r.Context(), runnerID(r), req.ID, req.FlowName)
	if errors.Is(err, store.ErrIntentDenied) {
		// Names and states only; an intent never holds a value.
		_ = a.st.Audit(r.Context(), actor(r), "execution_intent.denied", req.FlowName, map[string]any{
			"reason": strings.TrimPrefix(err.Error(), store.ErrIntentDenied.Error()+": "),
		})
		writeErrCode(w, http.StatusForbidden, "flow_not_assigned", errIntentDenied)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("opening an execution intent failed"))
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "execution_intent.open", intent.ID, map[string]any{
		"flow": intent.FlowName, "version": intent.FlowVersion, "assignment": intent.Assignment,
	})
	writeJSON(w, http.StatusCreated, intent)
}

// issueTaskGrant turns an execution intent into the capability that resolves
// its secrets (ADR-0055 §3).
//
// It takes no flow name. The intent already carries one, chosen by the hub,
// pinned to a published version — and a request that could name its own flow
// here would put the vulnerability straight back.
func (a *api) issueTaskGrant(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ExecutionID string   `json:"execution_id"`
		SecretNames []string `json:"secret_names"`
		Connections []string `json:"connection_names"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.ExecutionID == "" {
		writeErr(w, http.StatusUnprocessableEntity,
			errors.New("execution_id is required (ADR-0055 §3)"))
		return
	}
	if len(req.SecretNames) > 100 || len(req.Connections) > 100 {
		writeErr(w, http.StatusBadRequest,
			errors.New("secret_names and connection_names are limited to 100 each"))
		return
	}

	grant, err := a.st.IssueGrantForIntent(r.Context(),
		req.ExecutionID, runnerID(r), req.SecretNames, req.Connections)
	if errors.Is(err, store.ErrIntentDenied) {
		_ = a.st.Audit(r.Context(), actor(r), "execution_intent.denied", req.ExecutionID, map[string]any{
			"reason":  strings.TrimPrefix(err.Error(), store.ErrIntentDenied.Error()+": "),
			"secrets": req.SecretNames, "connections": req.Connections,
		})
		writeErrCode(w, http.StatusForbidden, "task_grant_denied", errGrantDenied)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, errors.New("task grant issue failed"))
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "task_grant.issue", grant.ID, map[string]any{
		"execution": req.ExecutionID, "trigger": "non-queue",
		"secrets": req.SecretNames, "connections": req.Connections,
	})
	writeJSON(w, http.StatusCreated, grant)
}
