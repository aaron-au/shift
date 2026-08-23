// Package api is the hub's HTTP control API (ADR-0009): admin endpoints
// for flows/tasks/runner-tokens behind the admin bearer token, and runner
// endpoints (register/lease/heartbeat/complete/fail) behind per-runner
// bearer secrets. JSON in, JSON out, stdlib mux only. The hub never sees
// payload data — documents and results are control-plane metadata.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/aaron-au/shift/hub/internal/connpolicy"
	"github.com/aaron-au/shift/hub/internal/gwpush"
	"github.com/aaron-au/shift/hub/internal/oidcauth"
	"github.com/aaron-au/shift/hub/internal/perm"
	"github.com/aaron-au/shift/hub/internal/pki"
	"github.com/aaron-au/shift/hub/internal/ratelimit"
	"github.com/aaron-au/shift/hub/internal/scheduler"
	"github.com/aaron-au/shift/hub/internal/secrets"
	"github.com/aaron-au/shift/hub/internal/store"
	"github.com/aaron-au/shift/pkg/flowdoc"
	"github.com/aaron-au/shift/pkg/httpsec"
)

// Options configure the API.
type Options struct {
	// AdminToken is the break-glass admin credential (min 16 bytes when
	// set). Optional once OIDC is configured; at least one of the two is
	// required.
	AdminToken string
	// OIDC verifies human bearer tokens / session cookies. Optional.
	OIDC *oidcauth.Verifier
	// OIDCFlow enables the dashboard's browser login (/auth/*). Optional;
	// requires OIDC.
	OIDCFlow *oidcauth.Flow
	// Secrets enables the secrets endpoints. Optional (absent without a
	// configured KEK).
	Secrets *secrets.Service
	// SchedStatus reports the scheduler loop's last pass for /api/v1/stats.
	// Optional (tests and API-only deployments).
	SchedStatus func() scheduler.Status
	// ConnectorPolicy is the per-deployment connector capability policy:
	// disallowed connectors are hidden from listing/resolution and rejected
	// at deploy. Optional; nil allows everything (self-hosted default).
	ConnectorPolicy *connpolicy.Policy
	// RunnerCA issues and anchors runner client certificates (ADR-0044).
	// Optional; nil leaves the runner realm on bearer secrets, which is what
	// a deployment terminating TLS at a proxy needs.
	RunnerCA *pki.CA
	// Gateways dials gateways to adopt them and push configuration (ADR-0049).
	// Nil on a hub with no gateway CA configured, which makes adoption a 503
	// rather than a half-working trust path.
	Gateways *gwpush.Client
	// GatewayTokenTTL bounds how long an unclaimed gateway install token is
	// useful (default one hour).
	GatewayTokenTTL time.Duration
	// RunnerAuth decides which runner credentials are accepted: "mtls",
	// "bearer" or "both" (default). A deployment that has cut over should set
	// "mtls" — "we support both forever" is how the weaker credential stays
	// alive.
	RunnerAuth RunnerAuthMode
	// LeaseTTL is how long a claimed task stays leased between heartbeats
	// (default 30s).
	LeaseTTL time.Duration
	// LeasePoll is the claim re-check interval inside a long-poll lease
	// request (default 200ms).
	LeasePoll time.Duration
	// MaxLeaseWait caps a lease request's long-poll (default 30s).
	MaxLeaseWait time.Duration
	// MetricsHandler serves GET /metrics (Prometheus scrape, M6a). Optional;
	// unauthenticated like the dashboard root — gate by network posture.
	MetricsHandler http.Handler
	// RateLimit throttles the control API per identity/IP (M6c, ADR-0021).
	// Optional; nil (or a class with RPS<=0) disables limiting.
	RateLimit *ratelimit.Limiter
	// RecordHTTP records per-request metrics (method, matched route, status,
	// duration seconds). Optional; nil disables HTTP metrics. Passed as a func
	// so the api package stays free of the telemetry dependency (issue #7).
	RecordHTTP func(ctx context.Context, method, route string, status int, seconds float64)
}

func (o *Options) defaults() error {
	if o.AdminToken == "" && o.OIDC == nil {
		return errors.New("api: an admin realm is required — configure OIDC or a break-glass admin token")
	}
	if o.AdminToken != "" && len(o.AdminToken) < 16 {
		return errors.New("api: admin token must be at least 16 characters")
	}
	if o.OIDCFlow != nil && o.OIDC == nil {
		return errors.New("api: OIDCFlow requires OIDC")
	}
	mode, err := ParseRunnerAuthMode(string(o.RunnerAuth))
	if err != nil {
		return err
	}
	o.RunnerAuth = mode
	if o.RunnerAuth == RunnerAuthMTLS && o.RunnerCA == nil {
		// Refusing at startup beats a hub that accepts no runner at all and
		// reports it one 401 at a time.
		return errors.New(`api: runner auth "mtls" needs a runner CA (SHIFT_HUB_RUNNER_CA_CERT/KEY)`)
	}
	if o.LeaseTTL <= 0 {
		o.LeaseTTL = 30 * time.Second
	}
	if o.LeasePoll <= 0 {
		o.LeasePoll = 200 * time.Millisecond
	}
	if o.MaxLeaseWait <= 0 {
		o.MaxLeaseWait = 30 * time.Second
	}
	return nil
}

type api struct {
	st   *store.Store
	opts Options
}

// Handler builds the hub's HTTP handler.
func Handler(st *store.Store, opts Options) (http.Handler, error) {
	if err := opts.defaults(); err != nil {
		return nil, err
	}
	a := &api{st: st, opts: opts}
	mux := http.NewServeMux()

	// Dashboard page (static; its data calls are authenticated). The
	// authinfo probe is unauthenticated so the login page knows whether
	// to offer OIDC — it reveals only which login methods exist.
	mux.HandleFunc("GET /", a.publicLimit(a.dashboard))
	mux.HandleFunc("GET /api/v1/authinfo", a.publicLimit(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{
			"oidc_login":  opts.OIDCFlow != nil,
			"break_glass": opts.AdminToken != "",
		})
	}))
	mux.Handle("GET /api/v1/stats", a.can(perm.ExecRead, a.stats))
	mux.Handle("GET /api/v1/audit", a.can(perm.AuditRead, a.listAudit)) // M6b

	if opts.MetricsHandler != nil {
		// publicLimit fronts the scrape (no-op unless the public class is
		// configured): each scrape drives platform-wide aggregate queries, so
		// an unauthenticated tight loop must not amplify DB load (ADR-0020/0021).
		mux.Handle("GET /metrics", a.publicLimit(opts.MetricsHandler.ServeHTTP))
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := a.st.Ping(r.Context()); err != nil {
			http.Error(w, "db unreachable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	// Human realm. Every route names the ONE permission it needs (ADR-0054):
	// reading the flow list and rotating the KEK were the same privilege
	// before this, and so were listing runners and publishing a connector.
	mux.Handle("POST /api/v1/runner-tokens", a.can(perm.RunnersAdmin, a.createRunnerToken))
	mux.Handle("GET /api/v1/runners", a.can(perm.RunnersRead, a.listRunners))
	mux.Handle("DELETE /api/v1/runners/{id}", a.can(perm.RunnersAdmin, a.deleteRunner))                 // ADR-0044: decommission = revoke
	mux.Handle("POST /api/v1/gateways", a.can(perm.GatewaysAdmin, a.createGateway))                     // ADR-0049
	mux.Handle("GET /api/v1/gateways", a.can(perm.GatewaysRead, a.listGateways))                        // ADR-0049
	mux.Handle("GET /api/v1/gateways/{id}", a.can(perm.GatewaysRead, a.getGateway))                     // ADR-0049
	mux.Handle("POST /api/v1/gateways/{id}/adopt", a.can(perm.GatewaysAdmin, a.adoptGateway))           // ADR-0049 §2
	mux.Handle("POST /api/v1/gateways/{id}/rotate", a.can(perm.GatewaysAdmin, a.rotateGatewayAdoption)) // ADR-0049 §4
	mux.Handle("DELETE /api/v1/gateways/{id}", a.can(perm.GatewaysAdmin, a.deleteGateway))              // deletion = revocation
	mux.Handle("PUT /api/v1/gateways/{id}/trusted-proxies", a.can(perm.GatewaysAdmin, a.setGatewayTrustedProxies))
	mux.Handle("POST /api/v1/routes", a.can(perm.GatewaysAdmin, a.createRoute))        // ADR-0038 §5
	mux.Handle("GET /api/v1/routes", a.can(perm.GatewaysRead, a.listRoutes))           // ADR-0038 §5
	mux.Handle("DELETE /api/v1/routes/{id}", a.can(perm.GatewaysAdmin, a.deleteRoute)) // ADR-0038 §5
	mux.Handle("POST /api/v1/routes/{id}/rotate-token", a.can(perm.GatewaysAdmin, a.rotateRouteToken))
	mux.Handle("GET /api/v1/gateways/sync", a.runner(a.syncGateways))                                                            // ADR-0038 §4
	mux.Handle("GET /api/v1/connectors/{name}/versions/{version}/references", a.can(perm.ConnectorsRead, a.connectorReferences)) // ADR-0047 §2
	mux.Handle("POST /api/v1/connectors/collect", a.can(perm.ConnectorsPublish, a.collectConnectors))                            // ADR-0047 §2
	mux.Handle("GET /api/v1/connectors/eol", a.can(perm.ConnectorsRead, a.listEOLs))                                             // ADR-0047 §7
	mux.Handle("POST /api/v1/connectors/{name}/versions/{version}/eol", a.can(perm.ConnectorsPublish, a.setConnectorEOL))        // ADR-0047 §7
	// Bulk upgrade, three staged steps (ADR-0047 §9).
	//
	// Batches live at their OWN prefix rather than under /connectors/. They are
	// not connector resources — a batch is a set of flow republishes — and the
	// nesting would also be ambiguous: `/connectors/upgrades/{id}` and
	// `/connectors/{name}/upgrade` both match `/connectors/upgrades/upgrade`,
	// with neither more specific, which stdlib routing rejects at registration.
	mux.Handle("GET /api/v1/connectors/{name}/upgrade", a.can(perm.ConnectorsRead, a.locateUpgrades))  // §9 step 1
	mux.Handle("POST /api/v1/connectors/{name}/upgrade/test", a.can(perm.ExecRun, a.stageUpgradeTest)) // §9 step 2
	mux.Handle("GET /api/v1/connector-upgrades", a.can(perm.ConnectorsRead, a.listUpgradeBatches))     // §9 audit
	mux.Handle("GET /api/v1/connector-upgrades/{id}", a.can(perm.ConnectorsRead, a.getUpgradeBatch))   // §9 progress
	// Step 3 republishes flows, so it is flows:publish and not a connector
	// permission: what it changes is which version of a flow runs.
	mux.Handle("POST /api/v1/connector-upgrades/{id}/publish", a.can(perm.FlowsPublish, a.publishUpgradeBatch))
	mux.Handle("PUT /api/v1/runners/{id}/labels", a.can(perm.RunnersAdmin, a.setRunnerLabels)) // ADR-0041 §3
	mux.Handle("PUT /api/v1/runners/{id}/tier", a.can(perm.RunnersAdmin, a.setRunnerTier))     // ADR-0048 §1
	mux.Handle("PUT /api/v1/flows/{name}", a.can(perm.FlowsWrite, a.deployFlow))
	mux.Handle("GET /api/v1/flows", a.can(perm.FlowsRead, a.listFlows))
	mux.Handle("GET /api/v1/flows/{name}", a.can(perm.FlowsRead, a.getFlow))
	mux.Handle("GET /api/v1/flows/{name}/graph", a.can(perm.FlowsRead, a.getFlowGraph))
	mux.Handle("POST /api/v1/flows/review", a.can(perm.FlowsRead, a.reviewFlow))             // ADR-0042 §7
	mux.Handle("GET /api/v1/flows/{name}/review", a.can(perm.FlowsRead, a.reviewStoredFlow)) // ADR-0042 §7
	mux.Handle("GET /api/v1/review-checks", a.can(perm.FlowsRead, a.listReviewChecks))
	// Authoring and PROMOTING are separate privileges — most of the value of
	// having roles at all (ADR-0054 §1).
	mux.Handle("POST /api/v1/flows/{name}/versions/{version}/publish", a.can(perm.FlowsPublish, a.publishFlow))
	mux.Handle("POST /api/v1/flows/{name}/execute", a.can(perm.ExecRun, a.executeFlow))
	mux.Handle("PUT /api/v1/flows/{name}/schedule", a.can(perm.FlowsWrite, a.putSchedule))
	mux.Handle("GET /api/v1/flows/{name}/schedule", a.can(perm.FlowsRead, a.getSchedule))
	mux.Handle("DELETE /api/v1/flows/{name}/schedule", a.can(perm.FlowsWrite, a.deleteSchedule))
	mux.Handle("GET /api/v1/schedules", a.can(perm.FlowsRead, a.listSchedules))
	mux.Handle("PUT /api/v1/webhooks/{name}", a.can(perm.FlowsWrite, a.putWebhook))
	mux.Handle("GET /api/v1/webhooks", a.can(perm.FlowsRead, a.listWebhooks))
	mux.Handle("DELETE /api/v1/webhooks/{name}", a.can(perm.FlowsWrite, a.deleteWebhook))
	mux.Handle("GET /api/v1/webhooks/sync", a.runner(a.syncWebhooks))
	mux.Handle("GET /api/v1/tasks", a.can(perm.ExecRead, a.listTasks))
	mux.Handle("GET /api/v1/executions", a.can(perm.ExecRead, a.listDirectExecutions))
	mux.Handle("GET /api/v1/usage", a.can(perm.ExecRead, a.usageReport))              // M6d
	mux.Handle("GET /api/v1/usage/events", a.can(perm.ExecRead, a.usageEventsExport)) // M6d export pull
	mux.Handle("GET /api/v1/tasks/{id}", a.can(perm.ExecRead, a.getTask))
	// /me needs no permission beyond being authenticated: it is how a caller
	// discovers what it may do, so gating it on a permission would make the
	// answer unreachable exactly when it is most needed.
	mux.Handle("GET /api/v1/me", a.authenticated(a.me))

	// User administration (ADR-0054). Grants are who MAY log in; users is who
	// HAS. Both are users:admin, which no role but admin carries.
	mux.Handle("GET /api/v1/users", a.can(perm.UsersAdmin, a.listUsers))
	mux.Handle("GET /api/v1/grants", a.can(perm.UsersAdmin, a.listGrants))
	mux.Handle("PUT /api/v1/grants", a.can(perm.UsersAdmin, a.putGrant))
	mux.Handle("DELETE /api/v1/grants/{id}", a.can(perm.UsersAdmin, a.deleteGrant))

	// Secrets (secrets:write manages; runners resolve). Absent without a KEK.
	if opts.Secrets != nil {
		mux.Handle("PUT /api/v1/secrets/{name}", a.can(perm.SecretsWrite, a.putSecret))
		mux.Handle("GET /api/v1/secrets", a.can(perm.SecretsRead, a.listSecrets))
		mux.Handle("DELETE /api/v1/secrets/{name}", a.can(perm.SecretsWrite, a.deleteSecret))
		mux.Handle("POST /api/v1/keys/rotate", a.can(perm.SecretsWrite, a.rotateKEK))
		mux.Handle("POST /api/v1/secrets/resolve", a.runner(a.resolveSecrets))
	}

	// Connections: reusable connector config (ADR-0034). Admin manages;
	// the runner realm resolves the ones its task references. Metadata
	// only — a connection carries secret REFERENCES, never values, so
	// this route serves documents and decrypts nothing.
	mux.Handle("PUT /api/v1/connections/{name}", a.can(perm.FlowsWrite, a.putConnection))
	mux.Handle("GET /api/v1/connections", a.can(perm.FlowsRead, a.listConnections))
	mux.Handle("GET /api/v1/connections/{name}", a.can(perm.FlowsRead, a.getConnection))
	mux.Handle("DELETE /api/v1/connections/{name}", a.can(perm.FlowsWrite, a.deleteConnection))
	mux.Handle("POST /api/v1/connections/resolve", a.runner(a.resolveConnections))
	// One-round-trip task bootstrap: connections + every secret needed,
	// including those the connections themselves reference (ADR-0035 §3).
	mux.Handle("POST /api/v1/task-config/resolve", a.runner(a.resolveTaskConfig))

	// Connector registry: publishing needs connectors:publish; resolve/fetch
	// and the trusted-key list serve runners too (their verification path).
	mux.Handle("POST /api/v1/publisher-keys", a.can(perm.ConnectorsPublish, a.addPublisherKey))
	mux.Handle("GET /api/v1/publisher-keys", a.canOrRunner(perm.ConnectorsRead, a.listPublisherKeys))
	mux.Handle("DELETE /api/v1/publisher-keys/{id}", a.can(perm.ConnectorsPublish, a.revokePublisherKey))
	mux.Handle("PUT /api/v1/connectors/{name}/versions/{version}", a.can(perm.ConnectorsPublish, a.uploadConnector))
	mux.Handle("GET /api/v1/connectors", a.can(perm.ConnectorsRead, a.listConnectors))
	mux.Handle("GET /api/v1/connectors/{name}/versions", a.can(perm.ConnectorsRead, a.listConnectorVersions))                 // M6e
	mux.Handle("POST /api/v1/connectors/{name}/versions/{version}/yank", a.can(perm.ConnectorsPublish, a.setConnectorYanked)) // M6e
	mux.Handle("GET /api/v1/connectors/{name}/resolve", a.canOrRunner(perm.ConnectorsRead, a.resolveConnector))
	mux.Handle("GET /api/v1/connectors/{name}/versions/{version}/artifact", a.canOrRunner(perm.ConnectorsRead, a.downloadConnector))

	// Dashboard browser login.
	if opts.OIDCFlow != nil {
		mux.HandleFunc("GET /auth/login", a.publicLimit(a.login))
		mux.HandleFunc("GET /auth/callback", a.publicLimit(a.callback))
		mux.HandleFunc("GET /auth/logout", a.publicLimit(a.logout))
	}

	// Runner realm. Registration authenticates by single-use token in the
	// body; everything else by the runner's bearer secret.
	// publicLimit: registration is pre-auth and consumes a single-use token
	// against the DB — throttle it like the other anonymous routes to bound
	// online token brute-force and write-DoS (ADR-0021).
	mux.HandleFunc("POST /api/v1/runners/register", a.publicLimit(a.register))
	// Renewal rides the runner's CURRENT certificate — no operator token, or a
	// fleet would need a human in the loop every day (ADR-0044).
	mux.Handle("POST /api/v1/runners/certificate", a.runner(a.renewCertificate))
	mux.Handle("POST /api/v1/lease", a.runner(a.lease))
	// The non-queue capability, in two steps (ADR-0055 §3). Webhook, gateway,
	// direct and synchronous executions have no lease to carry a grant, so the
	// runner DECLARES the execution and the hub decides whether to authorize
	// it — against an enabled webhook or a matching gateway route, on a
	// PUBLISHED version it names itself. The grant is then computed from that
	// one pinned version and nothing else. Neither route accepts a flow name
	// as an authorization input; that was the 2026-08-23 finding.
	//
	// Every queued task's grant comes from /lease instead, issued inside the
	// claim transaction, where the lease is already the assignment.
	mux.Handle("POST /api/v1/executions/intent", a.runner(a.openExecutionIntent))
	mux.Handle("POST /api/v1/task-grants", a.runner(a.issueTaskGrant))
	mux.Handle("POST /api/v1/tasks/{id}/heartbeat", a.runner(a.heartbeat))
	mux.Handle("POST /api/v1/tasks/{id}/complete", a.runner(a.complete))
	mux.Handle("POST /api/v1/tasks/{id}/fail", a.runner(a.fail))
	mux.Handle("POST /api/v1/executions", a.runner(a.reportExecution))
	// Caller-facing async status (ADR-0042 §3). Runner realm throughout: the
	// hub never speaks to the caller, and the gateway never dials inward.
	mux.Handle("POST /api/v1/execution-status", a.runner(a.acceptExecution))
	mux.Handle("POST /api/v1/execution-status/{id}/finish", a.runner(a.finishExecution))
	mux.Handle("GET /api/v1/execution-status/{id}", a.runner(a.getExecutionStatus))

	return httpsec.Headers(a.observe(routerErrors(mux))), nil
}

type reqIDKey struct{}

// newRequestID returns a short random correlation id for one request.
func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// RequestID returns the correlation id attached to a request context (""
// if none). Handlers/logs use it to tie work to one request.
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(reqIDKey{}).(string)
	return id
}

// statusRecorder captures the response status for the access log + metrics.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// observe wraps the mux with a correlation id (echoed as X-Request-Id and put
// on the context), a structured access log, and per-route HTTP metrics
// (issue #7). The route label is the matched mux pattern (bounded), read after
// routing; never the raw path. Payload/secret values never enter a log or a
// metric label (two-plane split).
func (a *api) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := newRequestID()
		w.Header().Set("X-Request-Id", rid)
		ctx := context.WithValue(r.Context(), reqIDKey{}, rid)
		sr := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(sr, r.WithContext(ctx))
		dur := time.Since(start)

		route := r.Pattern // matched pattern, e.g. "GET /api/v1/flows/{name}"
		if route == "" {
			route = "other"
		}
		if a.opts.RecordHTTP != nil {
			a.opts.RecordHTTP(ctx, r.Method, route, sr.status, dur.Seconds())
		}
		// The access line carries an event name like every other record
		// (ADR-0046 §3), so "show me every request" and "show me every
		// certificate renewal" are the same query shape.
		slog.LogAttrs(ctx, slog.LevelInfo, "http request",
			slog.String("event", "hub.request"),
			slog.String("request", rid),
			slog.String("method", r.Method),
			slog.String("route", route),
			slog.Int("status", sr.status),
			slog.Int64("duration_ms", dur.Milliseconds()),
		)
	})
}

// --- auth -----------------------------------------------------------------

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const p = "Bearer "
	if !strings.HasPrefix(h, p) {
		return ""
	}
	return strings.TrimSpace(h[len(p):])
}

// --- helpers ----------------------------------------------------------------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Warn("encoding a response failed", "event", "hub.response.encode_failed", "error", err.Error())
	}
}

// apiErr is the stable error envelope (ADR-0023). The HTTP status is the
// primary, coarse category (also on the status line); `code` is an OPTIONAL
// finer machine-readable discriminator, present only where several distinct
// conditions share one status (e.g. 422 = invalid-flow vs not-published vs
// reserved-key) so a client can branch without matching the human `message`.
type apiErr struct {
	Status  int    `json:"status"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message"`
}

// writeErr emits the envelope with status + message (no finer code).
func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]apiErr{"error": {Status: code, Message: err.Error()}})
}

// writeErrCode emits the envelope with a finer machine-readable code, for the
// sub-status cases a client needs to distinguish programmatically.
func writeErrCode(w http.ResponseWriter, code int, machineCode string, err error) {
	writeJSON(w, code, map[string]apiErr{"error": {Status: code, Code: machineCode, Message: err.Error()}})
}

// writeLookupErr answers a read that could not find what it was asked for.
// ErrNotFound is a 404 and anything else is ours to own, which is the same
// two-line shape every lookup handler was writing out longhand.
func writeLookupErr(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) || store.IsMalformedID(err) {
		// A malformed id is a client mistake, not a broken hub. Postgres
		// rejects it while parsing the UUID, which surfaces as a driver error
		// and used to become a 500 — telling an operator the server had failed
		// when their URL was simply wrong.
		writeErr(w, http.StatusNotFound, err)
		return
	}
	writeErr(w, http.StatusInternalServerError, err)
}

// readBody decodes a bounded JSON body ({} for an empty body).
func readBody(r *http.Request, into any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, into)
}

// --- admin handlers ---------------------------------------------------------

func (a *api) createRunnerToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TTLSeconds int `json:"ttl_seconds"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	token, expires, err := a.st.CreateRegistrationToken(r.Context(), time.Duration(req.TTLSeconds)*time.Second)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "runner-token.create", "", nil)
	writeJSON(w, http.StatusCreated, map[string]any{"token": token, "expires_at": expires})
}

func (a *api) listRunners(w http.ResponseWriter, r *http.Request) {
	runners, err := a.st.Runners(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runners": runners})
}

// deleteRunner decommissions a runner. Under mTLS this is how a certificate
// stops being honoured (ADR-0044 §2): the name it carries no longer resolves.
func (a *api) deleteRunner(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	err := a.st.DeleteRunner(r.Context(), id)
	if err != nil {
		writeLookupErr(w, err)
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "runner.delete", id, nil)
	// Decommissioning must REACH the gateways, or a revoked runner keeps being
	// handed inbound work by every gateway still holding the old roster.
	a.rosterChanged(r.Context())
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) deployFlow(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	doc, err := flowdoc.Parse(raw)
	if err != nil {
		writeErrCode(w, http.StatusUnprocessableEntity, "flow_invalid", err)
		return
	}
	if doc.Name != name {
		writeErr(w, http.StatusUnprocessableEntity,
			fmt.Errorf("document name %q does not match URL flow %q", doc.Name, name))
		return
	}
	if err := a.checkSecretRefs(r, doc); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if err := a.checkConnectorPolicy(doc); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if err := a.checkConnectionRefs(r, doc); err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	version, err := a.st.DeployFlow(r.Context(), name, raw)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "flow.deploy", name, map[string]int{"version": version})
	// Notices ride on the deploy rather than needing a second call: the moment
	// a developer has just shipped something is the moment they will read
	// "this deploys as an asynchronous web call" (ADR-0042 §7). They never
	// block — the deploy above has already happened.
	writeJSON(w, http.StatusCreated, map[string]any{
		"name": name, "version": version,
		// Plus the registry-derived ones: how far behind each pinned connector
		// is, and what crossing that span would mean (ADR-0047 §5/§6). A draft
		// is usually unpinned, so this is normally silent — it speaks when an
		// author has pinned deliberately, or is editing a published flow.
		"notices": append(append(flowdoc.Review(doc), a.eolNotices(r, doc)...),
			a.currencyNotices(r.Context(), doc)...),
	})
}

func (a *api) listFlows(w http.ResponseWriter, r *http.Request) {
	flows, err := a.st.Flows(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flows": flows})
}

// getFlow returns a flow and one version's document.
//
// The default stays the PUBLISHED version — that is what "the flow" means to
// anything running it — but a design-time caller wants a different one.
// `?version=latest` opens the newest draft, which is what the builder needs:
// a flow deployed and not yet published could otherwise not be opened for
// editing at all, and the error said "no published version" to somebody who
// was trying to create the first one. `?version=N` opens a specific one, so
// the version picker can show what it is about to roll back to.
func (a *api) getFlow(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	version, err := a.flowVersionParam(r, name)
	if errors.Is(err, errBadVersionParam) {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	if err != nil {
		writeLookupErr(w, err)
		return
	}
	f, doc, err := a.st.GetFlow(r.Context(), name, version)
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrNotPublished) {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flow": f, "document": doc})
}

// flowVersionParam resolves the ?version= selector: absent = published (0),
// "latest" = the newest version whether or not it is published, or an explicit
// number.
func (a *api) flowVersionParam(r *http.Request, name string) (int, error) {
	raw := r.URL.Query().Get("version")
	switch raw {
	case "", "0", "published":
		return 0, nil
	case "latest":
		f, err := a.st.FlowByName(r.Context(), name)
		if err != nil {
			return 0, err
		}
		return f.LatestVersion, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: %q", errBadVersionParam, raw)
	}
	return v, nil
}

// errBadVersionParam separates "you asked for a version that is not a version"
// (422 — the request is wrong) from "that version does not exist" (404).
var errBadVersionParam = errors.New(`version must be a number, "latest" or "published"`)

// getFlowGraph returns the published flow's render graph (nodes + typed
// outcome edges) for the studio — data-free, no payload.
func (a *api) getFlowGraph(w http.ResponseWriter, r *http.Request) {
	_, doc, err := a.st.GetFlow(r.Context(), r.PathValue("name"), 0)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	parsed, err := flowdoc.Parse(doc)
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	g, err := parsed.GraphView()
	if err != nil {
		writeErr(w, http.StatusUnprocessableEntity, err)
		return
	}
	writeJSON(w, http.StatusOK, g)
}

// publishFlow marks a version published (POST .../versions/{version}/publish).
func (a *api) publishFlow(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	version, err := strconv.Atoi(r.PathValue("version"))
	if err != nil || version < 1 {
		writeErr(w, http.StatusBadRequest, errors.New("version must be a positive integer"))
		return
	}
	if err := a.publishGate(r, name, version); err != nil {
		status, code := publishRefusal(err)
		writeErrCode(w, status, code, err)
		return
	}
	err = a.st.PublishFlow(r.Context(), name, version)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = a.st.Audit(r.Context(), actor(r), "flow.publish", name, map[string]int{"version": version})
	// Publish is the last point at which changing your mind is cheap, so the
	// notices are repeated here even though deploy already showed them: the
	// two are often days apart, and often different people.
	writeJSON(w, http.StatusOK, map[string]any{
		"name": name, "published_version": version, "notices": a.noticesWithCurrency(r, name, version),
	})
}

func (a *api) executeFlow(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Version        int    `json:"version"`
		IdempotencyKey string `json:"idempotency_key"`
		MaxAttempts    int    `json:"max_attempts"`
		// Test flags this execution as a TEST run (ADR-0048 §3): metered
		// separately, excluded from billing, and claimable by a test runner.
		// It must be stated explicitly — this and the studio's run-now are the
		// only two things that can set it. Never a schedule, never a webhook.
		Test bool `json:"test,omitempty"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// The scheduler derives its dedup keys as "sched:<id>:<tick>"; a
	// user key in that namespace could silently absorb a tick.
	if strings.HasPrefix(req.IdempotencyKey, "sched:") {
		writeErrCode(w, http.StatusUnprocessableEntity, "idempotency_key_reserved", errors.New(`idempotency keys may not use the reserved "sched:" prefix`))
		return
	}
	enqueue := a.st.Enqueue
	if req.Test {
		enqueue = a.st.EnqueueTest
	}
	id, err := enqueue(r.Context(), r.PathValue("name"), req.Version, req.IdempotencyKey, req.MaxAttempts)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if errors.Is(err, store.ErrNotPublished) {
		writeErrCode(w, http.StatusConflict, "flow_not_published", err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	// Audited WITH the tier: §4 wants test usage visible, and "who ran what on
	// which capacity" starts here rather than in the metering export.
	_ = a.st.Audit(r.Context(), actor(r), "task.enqueue", id, map[string]any{"test": req.Test})
	writeJSON(w, http.StatusAccepted, map[string]string{"task_id": id})
}

func (a *api) listTasks(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	tasks, err := a.st.Tasks(r.Context(), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (a *api) getTask(w http.ResponseWriter, r *http.Request) {
	t, err := a.st.GetTask(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	attempts, err := a.st.TaskAttempts(r.Context(), t.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": t, "attempts": attempts})
}

// --- runner handlers --------------------------------------------------------

func (a *api) register(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Token string `json:"token"`
		Name  string `json:"name"`
		// CSR (base64 DER) asks for a client certificate instead of a bearer
		// secret (ADR-0044 §1). Its presence is the runner's choice of
		// credential; the hub's mode decides whether that choice is allowed.
		CSR string `json:"csr,omitempty"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if req.Token == "" || req.Name == "" {
		writeErr(w, http.StatusBadRequest, errors.New("token and name are required"))
		return
	}
	if req.CSR != "" {
		if !a.opts.RunnerAuth.allowsMTLS() {
			writeErrCode(w, http.StatusBadRequest, "mtls_unavailable",
				errors.New("this hub does not accept certificate-authenticated runners"))
			return
		}
		a.registerCert(w, r, req.Token, req.Name, req.CSR)
		return
	}
	if !a.opts.RunnerAuth.allowsBearer() {
		// A deployment that has cut over must refuse the weaker credential at
		// the point it would be ISSUED, not only where it would be accepted —
		// otherwise the secret exists on disk and merely does not work yet.
		writeErrCode(w, http.StatusBadRequest, "csr_required",
			errors.New("this hub issues certificates only; send a csr"))
		return
	}
	id, secret, err := a.st.RegisterRunner(r.Context(), req.Token, req.Name)
	if errors.Is(err, store.ErrTokenInvalid) {
		writeErrCode(w, http.StatusUnauthorized, "registration_token_invalid", err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	_ = a.st.Audit(r.Context(), "runner:"+id, "runner.register", req.Name, nil)
	// A NEW runner changes every gateway's roster. Without this the runner
	// would poll, prove its identity, and be refused as "not in roster" until
	// some unrelated edit happened to bump the generation — a runner that
	// joined a quiet fleet would simply never come into service.
	a.rosterChanged(r.Context())
	writeJSON(w, http.StatusCreated, map[string]string{"runner_id": id, "secret": secret})
}

// lease long-polls the queue: it claims immediately when work is queued,
// otherwise re-checks every LeasePoll until wait_seconds (capped) elapse.
func (a *api) lease(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WaitSeconds int `json:"wait_seconds"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	wait := min(time.Duration(req.WaitSeconds)*time.Second, a.opts.MaxLeaseWait)
	deadline := time.Now().Add(wait)
	id := runnerID(r)

	for {
		t, err := a.st.Claim(r.Context(), id, a.opts.LeaseTTL)
		if err != nil {
			if r.Context().Err() != nil {
				return // client went away mid-poll
			}
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if t != nil {
			// The grant rides as a SIBLING of the task, not inside it
			// (ADR-0055 §1). store.Task is serialised by several other reads —
			// GetTask, the task list, the dashboard — and a plaintext
			// capability inside it would reach every one of them. It is
			// returned here once and never again.
			writeJSON(w, http.StatusOK, map[string]any{
				"task":              t,
				"lease_ttl_seconds": int(a.opts.LeaseTTL.Seconds()),
				"grant":             t.Grant,
			})
			return
		}
		if time.Now().After(deadline) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(a.opts.LeasePoll):
		}
	}
}

func (a *api) heartbeat(w http.ResponseWriter, r *http.Request) {
	// A heartbeat may carry a resume position (ADR-0037). Opaque bytes; the
	// hub stores them and never parses them. An absent or empty cursor leaves
	// any stored one untouched, so a runner heartbeats identically whether or
	// not its source can resume.
	var req struct {
		Checkpoint          []byte `json:"checkpoint,omitempty"`
		CheckpointConnector string `json:"checkpoint_connector,omitempty"`
		CheckpointVersion   string `json:"checkpoint_version,omitempty"`
	}
	if r.ContentLength > 0 {
		if err := readBody(r, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	err := a.st.HeartbeatWithCheckpoint(r.Context(), r.PathValue("id"), runnerID(r), a.opts.LeaseTTL,
		store.Checkpoint{Cursor: req.Checkpoint, Connector: req.CheckpointConnector, Version: req.CheckpointVersion})
	if errors.Is(err, store.ErrLeaseLost) {
		writeErrCode(w, http.StatusConflict, "lease_lost", err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// listDirectExecutions returns the account's recent direct executions.
func (a *api) listDirectExecutions(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	execs, err := a.st.DirectExecutions(r.Context(), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"executions": execs})
}

// reportExecution records a runner-reported direct (push) execution — a
// webhook / direct-API run that never entered the queue (ADR-0016). It is
// metadata only; no payload crosses to the hub.
func (a *api) reportExecution(w http.ResponseWriter, r *http.Request) {
	var e store.DirectExecution
	if err := readBody(r, &e); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if e.FlowName == "" || (e.State != "completed" && e.State != "failed") {
		writeErr(w, http.StatusUnprocessableEntity, errors.New("flow_name and a terminal state are required"))
		return
	}
	if e.Trigger == "" {
		e.Trigger = "api"
	}
	id, err := a.st.RecordDirectExecution(r.Context(), runnerID(r), e)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"id": id})
}

func (a *api) complete(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if len(raw) == 0 {
		raw = []byte(`{}`)
	}
	if !json.Valid(raw) {
		// The result is stored as opaque JSONB and never parsed, but opaque is
		// not the same as unchecked: passing invalid JSON through to Postgres
		// turns a client mistake into a 500, and a runner retrying on 5xx
		// would retry a request that can never succeed.
		writeErr(w, http.StatusBadRequest, errors.New("result must be a JSON document"))
		return
	}
	err = a.st.Complete(r.Context(), r.PathValue("id"), runnerID(r), raw)
	if errors.Is(err, store.ErrLeaseLost) {
		writeErrCode(w, http.StatusConflict, "lease_lost", err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *api) fail(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Error string `json:"error"`
	}
	if err := readBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	requeued, err := a.st.Fail(r.Context(), r.PathValue("id"), runnerID(r), req.Error)
	if errors.Is(err, store.ErrLeaseLost) {
		writeErrCode(w, http.StatusConflict, "lease_lost", err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	state := "failed"
	if requeued {
		state = "queued"
	}
	writeJSON(w, http.StatusOK, map[string]string{"state": state})
}
