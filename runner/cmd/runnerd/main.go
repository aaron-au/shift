// Command runnerd is the SHIFT runner: a stateless worker that executes
// integration flows through the streaming engine and connector
// subprocesses, governed by resource-based admission (ADR-0005). Two
// intakes over one task service (ADR-0008): the local HTTP API +
// dashboard, and — when a hub is configured — the hub lease loop (M3b).
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aaron-au/shift/pkg/flowdoc"
	"github.com/aaron-au/shift/pkg/shiftlog"
	"github.com/aaron-au/shift/runner/internal/api"
	"github.com/aaron-au/shift/runner/internal/auth"
	"github.com/aaron-au/shift/runner/internal/bind"
	"github.com/aaron-au/shift/runner/internal/connstore"
	"github.com/aaron-au/shift/runner/internal/gwclient"
	"github.com/aaron-au/shift/runner/internal/hubclient"
	"github.com/aaron-au/shift/runner/internal/leaseloop"
	"github.com/aaron-au/shift/runner/internal/ratelimit"
	"github.com/aaron-au/shift/runner/internal/service"
	"github.com/aaron-au/shift/runner/internal/task"
	"github.com/aaron-au/shift/runner/internal/telemetry"
	"github.com/aaron-au/shift/runner/internal/webhook"
)

// version is stamped via -ldflags at release build time.
var version = "dev"

// loopbackGateway reports whether a gateway control-listener URL addresses
// only this host. Anything else is reachable by something that is not the
// gateway, which is what makes an unauthenticated poll an interception path.
func loopbackGateway(addr string) bool {
	u, err := url.Parse(addr)
	if err != nil {
		return false // unparseable is not a reason to relax a security gate
	}
	host := u.Hostname()
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// applyMemoryLimit sets a soft heap ceiling from the admission budget unless
// the operator has set GOMEMLIMIT themselves.
func applyMemoryLimit(budget string) {
	if os.Getenv("GOMEMLIMIT") != "" {
		return // the operator's choice wins
	}
	n, err := parseSize(budget)
	if err != nil || n <= 0 {
		return // the budget is validated elsewhere; this is a backstop, not a gate
	}
	// Headroom above the admission budget: the budget governs task state, and
	// the process also holds connector pools, HTTP buffers and the runtime
	// itself. A ceiling at exactly the budget would spend the runner's life in
	// the collector.
	debug.SetMemoryLimit(n + n/2)
}

func main() {
	var (
		listen        = flag.String("listen", envOr("SHIFT_LISTEN", "127.0.0.1:8340"), "API/dashboard address (loopback by default; a non-loopback bind REQUIRES -users)")
		connectorDir  = flag.String("connector-dir", envOr("SHIFT_CONNECTOR_DIR", "bin"), "directory of shift-connector-* binaries")
		memBudget     = flag.String("mem-budget", envOr("SHIFT_MEM_BUDGET", "1GiB"), "admission budget (ADR-0005)")
		taskWatermark = flag.String("task-watermark", envOr("SHIFT_TASK_WATERMARK", "64MiB"), "per-task stateful-operator budget; spill beyond")
		spillDir      = flag.String("spill-dir", os.Getenv("SHIFT_SPILL_DIR"), "scratch dir (default: OS temp)")
		name          = flag.String("name", envOr("SHIFT_RUNNER_NAME", hostname()), "runner display name")
		hubURL        = flag.String("hub", os.Getenv("SHIFT_HUB_URL"), "hub base URL; enables the lease intake (M3b)")
		gatewayAddrs  = flag.String("gateways", os.Getenv("SHIFT_GATEWAYS"), "comma-separated gateway control-listener URLs to poll for inbound work (ADR-0038); added to the list the hub supplies, never replacing it; without a hub this is the whole list")
		flowsDir      = flag.String("flows-dir", os.Getenv("SHIFT_FLOWS_DIR"), "directory of {\"document\":<flow>} JSON files to register as webhooks at start-up (the hub is authoritative when attached)")
		gatewayPolls  = flag.Int("gateway-polls", envInt("SHIFT_GATEWAY_POLLS", 16), "parked polls per gateway; bounds concurrent inbound requests from one gateway (the resource governor is still the real ceiling)")
		hubCA         = flag.String("hub-ca", os.Getenv("SHIFT_HUB_CA_FILE"), "extra CA certificate for the hub (self-signed bundles)")
		credFile      = flag.String("cred-file", os.Getenv("SHIFT_HUB_CRED_FILE"), "persist/reuse the runner's hub identity here (reg tokens are single-use)")
		identityDir   = flag.String("identity-dir", os.Getenv("SHIFT_RUNNER_IDENTITY_DIR"),
			"mTLS identity bundle directory (ADR-0044); set it to authenticate to the hub with a client certificate instead of a bearer secret")
		connCache     = flag.String("connector-cache", envOr("SHIFT_CONNECTOR_CACHE", ""), "cache dir for registry-fetched connectors (default <spill-dir or temp>/shift-connectors)")
		requireSigned = flag.Bool("require-signed", os.Getenv("SHIFT_REQUIRE_SIGNED") == "1", "refuse local connector binaries; registry-verified artifacts only")
		users         = flag.String("users", os.Getenv("SHIFT_RUNNER_USERS"), "control-surface users \"user:bcrypt-hash:role;...\" (role: admin|operator|viewer); empty = open, and then only a loopback -listen will start")
		webhookRPS    = flag.Float64("rl-webhook-rps", envFloat("SHIFT_RUNNER_RL_WEBHOOK_RPS", 0), "per-{hook,IP} webhook ingress request/sec limit (0=off; M6c)")
		taskTimeout   = flag.Duration("task-timeout", envDuration("SHIFT_RUNNER_TASK_TIMEOUT", service.DefaultTaskTimeout), "max execution time per task; <=0 takes the default. There is no off — an unbounded task holds its admission reservation forever. Set a very long duration to opt out deliberately")
	)
	flag.Parse()

	// A process-level heap ceiling, defaulting to the admission budget.
	//
	// Everything else in the runner bounds memory by construction: streaming
	// makes RSS a function of batch size rather than payload size, and blocking
	// operators spill at their watermark. The exception is a `starlark` step —
	// fuel counts execution steps, not bytes, so a script can allocate heavily
	// in very few steps (ADR-0052 §4 documents the measurement).
	//
	// GOMEMLIMIT is a SOFT limit: crossing it makes the collector work harder
	// rather than failing an allocation. That is the useful behaviour here —
	// the runner degrades and its deadlines fire, instead of the OOM killer
	// taking the process out and losing every in-flight task rather than the
	// one at fault. An explicit GOMEMLIMIT in the environment always wins.
	applyMemoryLimit(*memBudget)
	// Structured logs on STDOUT (ADR-0046). Before anything else logs: the
	// runner had no structured logging at all, and the first line a runner
	// writes should already be filterable.
	shiftlog.Setup(shiftlog.Options{
		Component: shiftlog.ComponentRunner,
		Version:   version,
		Level:     envOr("SHIFT_RUNNER_LOG_LEVEL", os.Getenv("SHIFT_LOG_LEVEL")),
		Format:    os.Getenv("SHIFT_LOG_FORMAT"),
	})
	// Control-surface auth (ADR-0016), decided BEFORE anything with a side
	// effect. This surface executes supplied flows, registers webhooks, starts
	// benchmarks and serves ADR-0014 capture samples, so an off-host bind with
	// no users is refused rather than warned about — a warning is something an
	// operator reads after the incident.
	//
	// First, and not down beside the guard it configures, because hub
	// registration burns a SINGLE-USE token (ADR-0009). Refusing after that
	// would leave the operator unable to restart with the fix applied.
	if err := controlAuthErr(*listen, *users != ""); err != nil {
		slog.Error("refusing to start: the control API would be unauthenticated and reachable from other hosts",
			shiftlog.KeyEvent, "runner.control.unauthenticated", "listen", *listen)
		shiftlog.Fatalf("runnerd: %v", err)
	}

	// Env only — a flag would leak the token into process listings. The
	// token is single-use: each runner instance gets its own (ADR-0009).
	hubRegToken := os.Getenv("SHIFT_HUB_REG_TOKEN")
	if hubRegToken == "" {
		// Compose bundles hand the token over as a file.
		if p := os.Getenv("SHIFT_HUB_REG_TOKEN_FILE"); p != "" {
			raw, err := os.ReadFile(p) //nolint:gosec // G304: operator-configured token file (env)
			if err != nil {
				shiftlog.Fatalf("runnerd: SHIFT_HUB_REG_TOKEN_FILE: %v", err)
			}
			hubRegToken = strings.TrimSpace(string(raw))
		}
	}

	budget, err := parseSize(*memBudget)
	if err != nil {
		shiftlog.Fatalf("runnerd: -mem-budget: %v", err)
	}
	watermark, err := parseSize(*taskWatermark)
	if err != nil {
		shiftlog.Fatalf("runnerd: -task-watermark: %v", err)
	}

	// Hub connection first (when configured): the connector locator and
	// the lease intake both hang off the registered client.
	var client *hubclient.Client
	var locate func(ctx context.Context, name, version string) (string, error)
	// Held so the renewal loop can start alongside the lease loop, on the
	// context SIGTERM already cancels.
	var renewIdentity *hubclient.Identity
	if *hubURL != "" {
		hc, err := hubclient.HTTPClient(*hubCA)
		if err != nil {
			shiftlog.Fatalf("runnerd: %v", err)
		}
		regCtx, regCancel := context.WithTimeout(context.Background(), 90*time.Second)
		var runnerID string
		if *identityDir != "" {
			// mTLS (ADR-0044): the credential is a client certificate this
			// process holds the key for, and the key never leaves it.
			id, cl, err := hubclient.ConnectMTLS(regCtx, hc, *hubURL, *identityDir, hubRegToken, *name)
			regCancel()
			if err != nil {
				shiftlog.Fatalf("runnerd: hub registration: %v", err)
			}
			// The identity trusts the system store plus the control-plane CA;
			// an operator-supplied hub CA (self-signed bundles) is added on
			// top rather than replacing either.
			if *hubCA != "" {
				//nolint:gocritic // exitAfterDefer: startup-fatal; the renewal loop has not started yet
				pemBytes, err := os.ReadFile(*hubCA) //nolint:gosec // G304: operator-configured CA path
				if err != nil {
					shiftlog.Fatalf("runnerd: -hub-ca: %v", err)
				}
				if !id.TrustAlso(pemBytes) {
					shiftlog.Fatalf("runnerd: -hub-ca %s: no certificates found", *hubCA) //nolint:gosec // G706: operator-supplied path
				}
			}
			runnerID, client = id.RunnerID, cl
			renewIdentity = id
			slog.Info("registered with hub",
				shiftlog.KeyEvent, "runner.registered",
				shiftlog.KeyRunner, runnerID, "hub", *hubURL,
				"auth", "mtls", "cert_not_after", id.NotAfter().Format(time.RFC3339))
		} else {
			id, cl, err := hubclient.Connect(regCtx, hc, *hubURL, *credFile, hubRegToken, *name)
			regCancel()
			if err != nil {
				shiftlog.Fatalf("runnerd: hub registration: %v", err)
			}
			runnerID, client = id, cl
			slog.Info("registered with hub",
				shiftlog.KeyEvent, "runner.registered",
				shiftlog.KeyRunner, runnerID, "hub", *hubURL, "auth", "bearer")
		}

		cache := *connCache
		if cache == "" {
			base := *spillDir
			if base == "" {
				base = os.TempDir()
			}
			cache = base + "/shift-connectors"
		}
		var pinned [][]byte
		if raw := os.Getenv("SHIFT_TRUSTED_KEYS"); raw != "" {
			for k := range strings.SplitSeq(raw, ",") {
				key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(k))
				if err != nil {
					shiftlog.Fatalf("runnerd: SHIFT_TRUSTED_KEYS: %v", err)
				}
				pinned = append(pinned, key)
			}
		}
		cs, err := connstore.New(connstore.Options{Dir: cache, Client: client, PinnedKeys: pinned})
		if err != nil {
			shiftlog.Fatalf("runnerd: %v", err)
		}
		locate = cs.Ensure
	} else if *requireSigned {
		shiftlog.Fatalf("runnerd: -require-signed needs -hub (the registry is the only source of signed artifacts)")
	}

	svc := service.New(service.Options{
		ConnectorDir:    *connectorDir,
		MemBudget:       budget,
		TaskWatermark:   watermark,
		SpillDir:        *spillDir,
		LocateConnector: locate,
		RequireSigned:   *requireSigned,
		TaskTimeout:     *taskTimeout,
	})

	// Hub lease intake (M3b): lease work alongside the local API.
	var loop *leaseloop.Loop
	var hubStatus func() any
	loopCtx, loopCancel := context.WithCancel(context.Background())
	defer loopCancel()
	loopDone := make(chan struct{})
	if renewIdentity != nil {
		// Renewal is the runner's own job — unlike a gateway, it can dial out
		// (ADR-0044). A certificate that lapses stops the runner leasing, and
		// "the fleet went quiet overnight" is a bad way to discover the
		// renewal path was never written.
		go renewIdentity.RenewLoop(loopCtx, *hubURL)
	}
	if client != nil {
		loop = leaseloop.New(leaseloop.Options{Client: client, Service: svc})
		hubStatus = func() any { return loop.Status() }
		go func() { loop.Run(loopCtx); close(loopDone) }()
	} else {
		close(loopDone)
	}

	// Build the guard. Whether one is REQUIRED was settled at start-up,
	// before the hub token was spent.
	guard := auth.NewGuard(nil)
	if *users != "" {
		basic, err := auth.NewBasic(*users)
		if err != nil {
			shiftlog.Fatalf("runnerd: %v", err) //nolint:gocritic // exitAfterDefer: startup-fatal; process exits and the OS reclaims resources — deferred loopCancel() is moot
		}
		guard = auth.NewGuard(basic)
	}

	// Direct (push) executions never enter the hub queue; report their
	// metadata so the hub still sees fleet load + history (ADR-0016).
	// Best-effort, and only when attached to a hub.
	var report api.ExecReporter
	if client != nil {
		report = func(t task.Task, trigger string) {
			rep := hubclient.ExecutionReport{
				FlowName: t.Flow, Trigger: trigger, State: string(t.State),
				RecordsIn: t.RecordsIn, RecordsOut: t.RecordsOut,
				Error: t.Error, Started: t.Started, Finished: t.Finished,
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := client.ReportExecution(ctx, rep); err != nil {
				slog.Warn("reporting an execution to the hub failed",
					shiftlog.KeyEvent, "runner.execution.report_failed", shiftlog.KeyError, err.Error())
			}
		}
	}

	// Secret resolution for the runner-direct paths (webhook, execute, run).
	// A standalone runner gets a resolver with no fetch: a document that
	// references a secret then fails with a clear error instead of handing
	// the connector a reference object (ADR-0010, ADR-0035).
	//
	// These paths never enter the hub queue (ADR-0016), so they hold no lease
	// and arrive with no grant. The runner DECLARES the execution to the hub
	// and the hub decides whether to authorize it (ADR-0055 §3): a published
	// version must exist, and the hub must currently expose that flow to this
	// runner — an enabled webhook, or a gateway route whose selector this
	// runner's hub-asserted labels satisfy. The grant that follows is computed
	// from that one pinned version.
	//
	// The runner does not get to say which flow it is allowed to run, and it
	// does not get to say which version. Both used to be its word, and a
	// stolen runner credential could therefore mint capabilities for any flow
	// in the tenant — including references a developer had only ever put in an
	// unpublished draft.
	var taskFetch bind.Fetch
	if client != nil {
		taskFetch = bind.FetchFrom(
			func(ctx context.Context, g bind.Grant, flowName string, conns, secrets []string) (map[string]hubclient.Connection, map[string]string, error) {
				grant := hubclient.TaskGrant(g)
				if grant.ID == "" {
					// One invocation, one intent. The id is minted here rather
					// than reused across calls so that a second execution of
					// the same flow cannot spend the first one's authorization.
					intent, err := client.OpenExecutionIntent(ctx, newInvocationID(), flowName)
					if err != nil {
						return nil, nil, err
					}
					if grant, err = client.RequestTaskGrant(ctx, intent, conns, secrets); err != nil {
						return nil, nil, err
					}
				}
				return client.ResolveTaskConfig(ctx, grant, conns, secrets)
			},
			func(hc hubclient.Connection) bind.Connection {
				return bind.Connection{Connector: hc.Connector, Config: hc.Config}
			})
	}
	binder := bind.New(taskFetch)

	// Webhook registry (ADR-0016). Hub-attached runners have it filled by a
	// periodic sync (the hub is authoritative for config); standalone
	// runners populate it via the local PUT /api/webhooks endpoint.
	hooks := webhook.NewRegistry()
	if *flowsDir != "" {
		// Seed from a local directory. Useful for a standalone runner and for
		// container deployments where the flow ships as a mounted file, and
		// harmless alongside a hub: the sync below REPLACES the registry, so
		// the hub stays authoritative the moment it says anything.
		n, err := loadFlowDir(*flowsDir, hooks)
		if err != nil {
			shiftlog.Fatalf("runnerd: -flows-dir: %v", err)
		}
		slog.Info("loaded flows from disk",
			shiftlog.KeyEvent, "runner.flows.loaded", "flows", n, "dir", *flowsDir)
	}
	if client != nil {
		go syncWebhooks(loopCtx, client, hooks)
	}

	// Gateway intake (ADR-0038). Optional and absent by default: a deployment
	// whose flows are all scheduled or polled never runs a gateway, and
	// carries zero inbound attack surface as a result. The runner reaches OUT
	// to each gateway, so it needs no inbound reachability of its own — which
	// is what lets it sit behind a deny-all ingress policy.
	//
	// With a hub, the address list comes FROM the hub and the flag is a
	// static addition to it (ADR-0038 §4) — so a new gateway does not mean
	// redeploying every runner, and a runner whose labels match no route
	// polls nothing. Without a hub, the flag is the whole list.
	addrs := splitList(*gatewayAddrs)
	var discover func(context.Context) ([]gwclient.Gateway, error)
	if client != nil {
		discover = client.SyncGateways
	}
	// The runner's HUB identity is also its gateway identity (ADR-0041): one
	// certificate, issued by the control plane, presented wherever the runner
	// has to prove who it is. Reusing it rather than minting a second is what
	// makes "revoke this runner" mean one thing.
	//
	// It carries the control-plane roots too, so the runner VERIFIES the
	// gateway in the same handshake. That direction is the one that protects
	// payload: a runner that cannot tell a real gateway from anything
	// answering on that address will hand its response to whichever won.
	var gwTLS *tls.Config
	if renewIdentity != nil {
		gwTLS = renewIdentity.TLSConfig()
	}
	// Refuse the combination that looks like it works and is not authenticated.
	// A shared secret cannot tell this runner that the gateway is real, so an
	// off-host address without an identity is an interception path, not a
	// degraded mode (ADR-0041). Loopback is exempt: nothing else can reach it.
	if gwTLS == nil {
		for _, a := range addrs {
			if !loopbackGateway(a) {
				shiftlog.Fatalf("runnerd: gateway %q is not loopback and this runner has no mTLS "+
					"identity: register with a hub (-hub) so the control plane issues one, or point "+
					"-gateways at a loopback address. SHIFT_GATEWAY_TOKEN is not sufficient — a "+
					"shared secret cannot tell this runner that the gateway is real, so payload can "+
					"be delivered to anything that answers on that address", a)
			}
		}
	}
	if len(addrs) > 0 || discover != nil {
		gw := gwclient.New(gwclient.Options{
			Addrs:    addrs,
			Discover: discover,
			Service:  svc,
			Lookup: func(name string) (*flowdoc.Document, bool) {
				h, ok := hooks.Get(name)
				if !ok {
					return nil, false
				}
				return h.Parsed, true
			},
			Bind: func(ctx context.Context, doc *flowdoc.Document) (*flowdoc.Document, []string, error) {
				// Gateway ingress is a push trigger like a webhook: no lease,
				// so no grant to pass, and the binder's fetch declares the
				// execution to the hub instead (ADR-0055 §3). The route that
				// delivered this request is the assignment the hub checks.
				return binder.Apply(ctx, bind.Grant{}, doc)
			},
			// Caller-facing async status (ADR-0042 §3). Present only with a
			// hub: without one there is nowhere to record an accept, so the
			// runner still serves async requests and simply hands out no
			// status URL rather than one that would 404.
			Status:          statusReader(client),
			PollConcurrency: *gatewayPolls,
			TLS:             gwTLS,
			Token:           os.Getenv("SHIFT_GATEWAY_TOKEN"),
			Log:             slog.Default(),
			OnDone:          gatewayOnDone(report),
		})
		go gw.Run(loopCtx)
		slog.Info("gateway intake started (placement labels come from the hub, ADR-0041)",
			shiftlog.KeyEvent, "runner.gateway.intake",
			"gateways", len(addrs), "discovery", discover != nil, "mtls", gwTLS != nil)
	}

	// Webhook ingress rate limit (M6c, ADR-0021), keyed {hook, source IP}.
	// 0 = off (loopback/dev). Burst ~2x rps (min 1).
	wlBurst := int(*webhookRPS * 2)
	if wlBurst < 1 {
		wlBurst = 1
	}
	webhookLimit := ratelimit.New(map[string]ratelimit.Cfg{"webhook": {RPS: *webhookRPS, Burst: wlBurst}})
	defer webhookLimit.Stop()

	// Prometheus /metrics (M6a, ADR-0020) — sourced from the in-memory
	// service snapshot (governor, task totals, connector pool).
	metricsH, err := telemetry.NewRunner(func() telemetry.Snapshot {
		st := svc.Status()
		snap := telemetry.Snapshot{
			GovBudget: st.Governor.Budget, GovUsed: st.Governor.Used, GovPeak: st.Governor.Peak,
			MaxByMem:  st.MaxByMem,
			Submitted: st.Totals.Submitted, Completed: st.Totals.Completed, Failed: st.Totals.Failed,
			Stopped: st.Totals.Stopped,
			Waiting: st.Totals.Waiting, Running: st.Totals.Running, RecordsIn: st.Totals.RecordsIn,
		}
		for _, c := range st.Connectors {
			snap.Conns = append(snap.Conns, telemetry.ConnUse{Name: c.Name, InUse: int64(c.InUse)})
		}
		return snap
	}, func() map[string]int64 {
		return map[string]int64{"webhook": webhookLimit.Rejected("webhook")}
	})
	if err != nil {
		shiftlog.Fatalf("runnerd: metrics: %v", err)
	}

	srv := &http.Server{
		Addr: *listen,
		Handler: api.Handler(svc, api.Options{
			RunnerName: *name, Version: version, Started: time.Now(),
			HubStatus: hubStatus, Guard: guard, Report: report, Hooks: hooks,
			MetricsHandler: metricsH, WebhookLimit: webhookLimit, Binder: binder,
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		slog.Info("runner started",
			shiftlog.KeyEvent, "runner.started",
			"listen", *listen, "connectors", *connectorDir, "budget", *memBudget)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			shiftlog.Fatalf("runnerd: serve: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	<-stop
	slog.Info("draining (SIGTERM)", shiftlog.KeyEvent, "runner.draining")
	loopCancel() // stop leasing; in-flight leased tasks report before Run returns
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	select {
	case <-loopDone:
	case <-time.After(25 * time.Second):
		slog.Warn("lease loop drain timed out", shiftlog.KeyEvent, "runner.drain.timeout")
	}
	if err := svc.Close(25 * time.Second); err != nil {
		slog.Warn("shutdown incomplete", shiftlog.KeyEvent, "runner.stopped", shiftlog.KeyError, err.Error())
	} else {
		slog.Info("runner stopped", shiftlog.KeyEvent, "runner.stopped")
	}
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "runner"
	}
	return h
}

// loadFlowDir registers every *.json file in dir as a webhook, named after
// the file. It returns how many it registered.
//
// The hub remains authoritative: syncWebhooks REPLACES the registry wholesale,
// so anything seeded here survives only until the hub first speaks. That
// ordering is deliberate — a locally-mounted file must never be able to
// override, or silently resurrect, a flow the hub has retired.
func loadFlowDir(dir string, hooks *webhook.Registry) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: operator-configured directory
		if err != nil {
			return n, err
		}
		var req struct {
			Document json.RawMessage `json:"document"`
			Token    string          `json:"token"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return n, fmt.Errorf("%s: %w", e.Name(), err)
		}
		name := strings.TrimSuffix(e.Name(), ".json")
		// Validate at load, not at first request: a malformed flow mounted
		// into a container should fail the pod, not the caller who happens to
		// trigger it first.
		h, err := webhook.NewHook(name, req.Document, hashToken(req.Token))
		if err != nil {
			return n, fmt.Errorf("%s: %w", e.Name(), err)
		}
		hooks.Put(h)
		n++
	}
	return n, nil
}

// hashToken mirrors the API's per-hook token hashing: the plaintext is never
// stored, only its digest.
func hashToken(tok string) string {
	if tok == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(sum[:])
}

// newInvocationID mints the id one non-queue execution declares to the hub
// (ADR-0055 §3). Random rather than a sequence the hub owns, for the same
// reason the accept path's task id is (ADR-0042 §3a): a runner must be able to
// name an execution without coordinating first.
//
// A failure here is fatal to the execution rather than silently reusable: an
// id that repeated would collide with a previously declared invocation and be
// refused, which is the correct outcome but a confusing way to say "your
// entropy source is broken". The empty string the hub rejects with 422 says it
// plainly instead.
func newInvocationID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return ""
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // variant 10
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// gatewayOnDone adapts the hub reporter to the gateway intake's completion
// hook, and returns NIL when there is nothing to report to.
//
// The nil matters more than it looks. OnDone runs on its own goroutine, so a
// closure that called a nil reporter would panic THERE — and a panic in a
// goroutine takes the whole process down, on the first request a caller makes.
// A hub-less runner would serve exactly one gateway request and die.
// statusReader returns the hub-backed status recorder, or nil when this runner
// has no hub.
//
// The nil check is load-bearing rather than tidy: a typed nil wrapped in a
// non-nil interface would pass every `!= nil` test and panic on first use, on
// a goroutine, which takes the whole process down rather than failing one
// request. That exact shape has bitten this file once already (gatewayOnDone).
func statusReader(client *hubclient.Client) gwclient.StatusReader {
	if client == nil {
		return nil
	}
	return client
}

func gatewayOnDone(report api.ExecReporter) func(task.Task) {
	if report == nil {
		return nil
	}
	return func(t task.Task) { report(t, "gateway") }
}

// splitList parses a comma-separated list, dropping empties so a trailing
// comma or a blank env var does not become an address of "".
func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	mult := int64(1)
	suffixes := []struct {
		suffix string
		mult   int64
	}{
		{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10},
		{"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}, {"B", 1},
	}
	for _, sf := range suffixes {
		if strings.HasSuffix(s, sf.suffix) {
			mult = sf.mult
			s = strings.TrimSuffix(s, sf.suffix)
			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("bad size %q", s)
	}
	return int64(n * float64(mult)), nil
}

// syncWebhooks periodically pulls the runner's webhook configs from the hub
// and replaces the local registry (the hub is authoritative for attached
// runners). Best-effort: errors are logged and retried next tick.
func syncWebhooks(ctx context.Context, client *hubclient.Client, hooks *webhook.Registry) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		cfgs, err := client.SyncWebhooks(sctx)
		cancel()
		if err != nil {
			slog.Warn("webhook sync failed", shiftlog.KeyEvent, "runner.webhook.sync_failed", shiftlog.KeyError, err.Error())
		} else {
			hs := make([]webhook.Hook, 0, len(cfgs))
			for _, c := range cfgs {
				// Parse once per sync, not once per inbound request. One bad
				// document must not cost the runner every other hook, so it
				// is skipped and logged rather than aborting the replace.
				h, err := webhook.NewHook(c.Name, c.Document, c.TokenHash)
				if err != nil {
					slog.Warn("skipping a webhook with an invalid document",
						shiftlog.KeyEvent, "runner.webhook.invalid", "hook", c.Name, shiftlog.KeyError, err.Error())
					continue
				}
				hs = append(hs, h)
			}
			hooks.Replace(hs)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
