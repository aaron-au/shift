// Package hubclient is the runner's HTTP client for the hub control API
// (ADR-0009): registration, lease claims, heartbeats, and result
// reporting. Control-plane only — payload data never passes through it.
package hubclient

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"time"
)

// ErrLeaseLost mirrors the hub's 409: this runner no longer holds the
// task's lease and must abandon reporting for it.
var ErrLeaseLost = errors.New("hubclient: lease lost")

// Client talks to one hub as one registered runner.
type Client struct {
	base   string
	secret string
	hc     *http.Client
}

// New builds a client from a registered runner's bearer secret.
func New(baseURL, secret string) *Client {
	return &Client{
		base:   strings.TrimRight(baseURL, "/"),
		secret: secret,
		// Generous timeout: lease long-polls hold the connection ~30s.
		hc: &http.Client{Timeout: 90 * time.Second},
	}
}

// Register consumes a single-use registration token and returns the
// runner's issued identity plus a ready-to-use client.
func Register(ctx context.Context, baseURL, token, name string) (runnerID string, c *Client, err error) {
	return registerWith(ctx, http.DefaultClient, baseURL, token, name)
}

func registerWith(ctx context.Context, hc *http.Client, baseURL, token, name string) (runnerID string, c *Client, err error) {
	//nolint:errchkjson // a map[string]string has no unmarshalable value: this error cannot occur
	body, _ := json.Marshal(map[string]string{"token": token, "name": name})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(baseURL, "/")+"/api/v1/runners/register", bytes.NewReader(body))
	if err != nil {
		return "", nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("hubclient: register: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		return "", nil, fmt.Errorf("hubclient: register: %s", readErr(resp))
	}
	var out struct {
		RunnerID string `json:"runner_id"`
		Secret   string `json:"secret"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", nil, err
	}
	// The returned client keeps the standard 90s-timeout transport;
	// Connect swaps in a CA-trusting one when configured.
	return out.RunnerID, New(baseURL, out.Secret), nil
}

// TaskGrant is the task-scoped secret capability the hub issues alongside a
// lease (ADR-0055). It authorizes exactly the secrets and connections
// reachable from that task's document, for that runner, while that lease is
// live, ONCE.
//
// The token is plaintext and exists only in memory, for the life of one
// attempt. Never log it, never write it to disk, and never put it in an error
// — it is a credential, held to the same rule as the values it unlocks.
type TaskGrant struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// taskGrantHeader carries `<id>.<token>` on every resolve request.
const taskGrantHeader = "X-Shift-Task-Grant"

// header renders the grant for transport. A zero grant renders empty, which
// the hub refuses with 403 — the correct answer for a path that reached a
// resolve call without a capability.
func (g TaskGrant) header() string {
	if g.ID == "" || g.Token == "" {
		return ""
	}
	return g.ID + "." + g.Token
}

// LeasedTask is one claimed queue entry.
type LeasedTask struct {
	ID             string          `json:"id"`
	FlowName       string          `json:"flow_name"`
	FlowVersion    int             `json:"flow_version"`
	Document       json.RawMessage `json:"document"`
	IdempotencyKey string          `json:"idempotency_key"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`

	// Test marks this as a TEST execution (ADR-0048). The runner honours it by
	// making the test-only shapes live: @inject emits, @probe taps, @mock
	// stands in for a sink. The hub decides — a runner cannot promote its own
	// work to a test run, which would be a way to stop a sink writing.
	Test bool `json:"test,omitempty"`

	// Checkpoint is the resume position the previous attempt's sink confirmed
	// (ADR-0037), with the connector build that produced it. Opaque here — the
	// runner forwards it to the connector and never parses it. Empty on a
	// first attempt and for every non-resumable source.
	Checkpoint          []byte `json:"checkpoint,omitempty"`
	CheckpointConnector string `json:"checkpoint_connector,omitempty"`
	CheckpointVersion   string `json:"checkpoint_version,omitempty"`

	// Grant is the capability issued with this lease (ADR-0055). `json:"-"`
	// because it arrives as a sibling of the task in the lease response, not
	// inside it: the hub must never serialise a live token into a durable task
	// record, and mirroring that shape here keeps the two ends honest.
	Grant TaskGrant `json:"-"`
}

// Lease long-polls for work. Returns (nil, nil) when the queue stayed
// empty for the wait window.
func (c *Client) Lease(ctx context.Context, wait time.Duration) (*LeasedTask, time.Duration, error) {
	body := fmt.Sprintf(`{"wait_seconds":%d}`, int(wait.Seconds()))
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/lease", body)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil, 0, nil
	case http.StatusOK:
		var out struct {
			Task            LeasedTask `json:"task"`
			LeaseTTLSeconds int        `json:"lease_ttl_seconds"`
			Grant           TaskGrant  `json:"grant"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return nil, 0, err
		}
		out.Task.Grant = out.Grant
		return &out.Task, time.Duration(out.LeaseTTLSeconds) * time.Second, nil
	default:
		return nil, 0, fmt.Errorf("hubclient: lease: %s", readErr(resp))
	}
}

// Heartbeat extends the lease on a running task.
func (c *Client) Heartbeat(ctx context.Context, taskID string) error {
	return c.HeartbeatWithCheckpoint(ctx, taskID, nil, "", "")
}

// HeartbeatWithCheckpoint extends the lease and, when cur is non-empty,
// records the resume position with it (ADR-0037).
//
// It rides the heartbeat rather than a dedicated call so the position is
// gated by the same lease check that guards every other write: a runner whose
// lease expired has been superseded, and letting it record a cursor would let
// a zombie rewind the attempt that replaced it.
func (c *Client) HeartbeatWithCheckpoint(ctx context.Context, taskID string, cur []byte, connector, version string) error {
	body := ""
	if len(cur) > 0 {
		b, err := json.Marshal(struct {
			Checkpoint          []byte `json:"checkpoint"`
			CheckpointConnector string `json:"checkpoint_connector,omitempty"`
			CheckpointVersion   string `json:"checkpoint_version,omitempty"`
		}{cur, connector, version})
		if err != nil {
			return fmt.Errorf("hubclient: heartbeat checkpoint: %w", err)
		}
		body = string(b)
	}
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/tasks/"+taskID+"/heartbeat", body)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusConflict:
		return ErrLeaseLost
	default:
		return fmt.Errorf("hubclient: heartbeat: %s", readErr(resp))
	}
}

// Result is the execution report attached to a completed task.
type Result struct {
	RecordsIn     int64    `json:"records_in"`
	RecordsOut    int64    `json:"records_out"`
	SinkConfirmed int64    `json:"sink_confirmed,omitempty"`
	Ops           []OpStat `json:"ops,omitempty"`
	RunnerTaskID  string   `json:"runner_task_id,omitempty"`

	// Stopped reports that the flow ended on a deliberate @stop terminal and
	// StopStep names it (ADR-0031 §3). Metadata only — no payload, matching
	// the control-plane contract (ADR-0016). The hub keeps the result as
	// opaque JSON, so these ride along with no schema change; they exist so a
	// deliberate early exit is visible in the durable record rather than
	// indistinguishable from a flow that ran to its natural end.
	Stopped  bool   `json:"stopped,omitempty"`
	StopStep string `json:"stop_step,omitempty"`

	// Phases is the fixed-width "where did the time go" record (ADR-0020).
	Phases Phases `json:"phases,omitempty"`

	// Verified is one account per @verify node: how many records passed, how
	// many were rejected, and under which (field path, rule) pairs
	// (ADR-0053 §6). Like Stopped above it rides in the opaque result JSON,
	// so it needs no hub schema change.
	//
	// It is safe to send BECAUSE it carries no values. A path and a JSON
	// Schema keyword are metadata; the record that failed is payload, and the
	// hub holds none (ADR-0016). An author who needs the values has test-mode
	// capture, which is runner-only (ADR-0014).
	Verified []VerifyReport `json:"verified,omitempty"`
}

// VerifyReport, VerifyReasonCount and VerifyReason mirror the runner's task
// types in API form. Field layout must stay identical so the lease loop can
// convert directly.
type VerifyReport struct {
	Step     string              `json:"step"`
	In       int64               `json:"in"`
	Passed   int64               `json:"passed"`
	Rejected int64               `json:"rejected"`
	Reasons  []VerifyReasonCount `json:"reasons,omitempty"`
	Overflow int64               `json:"overflow,omitempty"`
}

type VerifyReasonCount struct {
	VerifyReason
	Count int64 `json:"count"`
}

type VerifyReason struct {
	Path string `json:"path"`
	Rule string `json:"rule"`
}

// Phases mirrors task.Phases in API form.
type Phases struct {
	AdmissionMS float64 `json:"admission_ms,omitempty"`
	BindMS      float64 `json:"bind_ms,omitempty"`
	RunMS       float64 `json:"run_ms,omitempty"`
	TotalMS     float64 `json:"total_ms,omitempty"`
}

// OpStat mirrors the runner's per-operator stats. Field layout matches
// task.OpStat so the lease loop can convert directly.
type OpStat struct {
	Name       string  `json:"name"`
	StepID     string  `json:"step_id,omitempty"`
	RecordsIn  int64   `json:"records_in"`
	RecordsOut int64   `json:"records_out"`
	Seconds    float64 `json:"seconds"`
	// Batches, WallSeconds and Bytes carry the diagnostic detail a customer
	// needs to find a bottleneck: batching gone wrong, time spent waiting
	// rather than working, and the data scale that record counts hide.
	// Field layout must stay identical to task.OpStat — the lease loop
	// converts between them directly.
	Batches     int64   `json:"batches,omitempty"`
	WallSeconds float64 `json:"wall_seconds,omitempty"`
	Bytes       int64   `json:"bytes,omitempty"`
}

// Complete reports success.
func (c *Client) Complete(ctx context.Context, taskID string, res Result) error {
	raw, err := json.Marshal(res)
	if err != nil {
		return err
	}
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/tasks/"+taskID+"/complete", string(raw))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusConflict:
		return ErrLeaseLost
	default:
		return fmt.Errorf("hubclient: complete: %s", readErr(resp))
	}
}

// ExecutionReport is the metadata for a direct (push) execution the runner
// ran outside the queue (webhook / direct API, ADR-0016). No payload.
type ExecutionReport struct {
	FlowName   string     `json:"flow_name"`
	Trigger    string     `json:"trigger"` // webhook | api
	State      string     `json:"state"`   // completed | failed
	RecordsIn  int64      `json:"records_in"`
	RecordsOut int64      `json:"records_out"`
	Error      string     `json:"error,omitempty"`
	Started    *time.Time `json:"started_at,omitempty"`
	Finished   *time.Time `json:"finished_at,omitempty"`
}

// ReportExecution tells the hub about a direct execution (fleet load +
// history). Best-effort: callers log and move on.
func (c *Client) ReportExecution(ctx context.Context, rep ExecutionReport) error {
	raw, err := json.Marshal(rep)
	if err != nil {
		return err
	}
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/executions", string(raw))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("hubclient: report execution: %s", readErr(resp))
	}
	return nil
}

// Fail reports a failed attempt; the hub decides requeue vs terminal.
func (c *Client) Fail(ctx context.Context, taskID, msg string) error {
	//nolint:errchkjson // a map[string]string has no unmarshalable value: this error cannot occur
	raw, _ := json.Marshal(map[string]string{"error": msg})
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/tasks/"+taskID+"/fail", string(raw))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusConflict:
		return ErrLeaseLost
	default:
		return fmt.Errorf("hubclient: fail: %s", readErr(resp))
	}
}

// ConnectorManifest is what a runner needs to fetch and verify one
// connector artifact (mirrors the hub's resolve response).
type ConnectorManifest struct {
	Name         string `json:"name"`
	Version      string `json:"version"`
	OS           string `json:"os"`
	Arch         string `json:"arch"`
	Digest       string `json:"digest"`        // hex SHA-256
	Signature    string `json:"signature"`     // base64 Ed25519
	PublisherKey string `json:"publisher_key"` // base64 Ed25519 public key
	SizeBytes    int64  `json:"size_bytes"`
	// Descriptor is base64 of the exact signed action-catalog bytes
	// (ADR-0018); empty for pre-descriptor (v1) artifacts. The runner
	// re-hashes it to verify the v2 manifest; it does not parse it.
	Descriptor string `json:"descriptor,omitempty"`
}

// ResolveConnector asks the hub for the named connector's manifest for
// this runner's platform (version "" = latest).
func (c *Client) ResolveConnector(ctx context.Context, name, version string) (ConnectorManifest, error) {
	path := fmt.Sprintf("/api/v1/connectors/%s/resolve?version=%s&os=%s&arch=%s",
		url.PathEscape(name), url.QueryEscape(version), runtime.GOOS, runtime.GOARCH)
	resp, err := c.do(ctx, http.MethodGet, path, "")
	if err != nil {
		return ConnectorManifest{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return ConnectorManifest{}, fmt.Errorf("hubclient: resolve connector %s: %s", name, readErr(resp))
	}
	var m ConnectorManifest
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&m); err != nil {
		return ConnectorManifest{}, fmt.Errorf("hubclient: resolve connector %s: %w", name, err)
	}
	return m, nil
}

// FetchConnector streams the manifest's artifact into w. The caller
// verifies digest+signature — this just moves bytes.
func (c *Client) FetchConnector(ctx context.Context, m ConnectorManifest, w io.Writer) error {
	path := fmt.Sprintf("/api/v1/connectors/%s/versions/%s/artifact?os=%s&arch=%s",
		url.PathEscape(m.Name), url.PathEscape(m.Version), m.OS, m.Arch)
	resp, err := c.do(ctx, http.MethodGet, path, "")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("hubclient: fetch connector %s: %s", m.Name, readErr(resp))
	}
	if _, err := io.Copy(w, resp.Body); err != nil {
		return fmt.Errorf("hubclient: fetch connector %s: %w", m.Name, err)
	}
	return nil
}

// PublisherKeys fetches the hub's trusted signing keys (raw Ed25519
// public keys) — the runner's default trust root for artifact
// verification.
func (c *Client) PublisherKeys(ctx context.Context) ([][]byte, error) {
	resp, err := c.do(ctx, http.MethodGet, "/api/v1/publisher-keys", "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hubclient: publisher keys: %s", readErr(resp))
	}
	var out struct {
		Keys []struct {
			PublicKey string `json:"public_key"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return nil, err
	}
	keys := make([][]byte, 0, len(out.Keys))
	for _, k := range out.Keys {
		raw, err := base64.StdEncoding.DecodeString(k.PublicKey)
		if err != nil {
			return nil, fmt.Errorf("hubclient: publisher keys: bad base64: %w", err)
		}
		keys = append(keys, raw)
	}
	return keys, nil
}

// ResolveSecrets decrypts the named secrets hub-side and returns their
// values. Callers must never log the returned map or wrap its contents
// into errors — names only.
//
// The grant is an explicit argument (ADR-0055), not a field on the client and
// not context state: a resolve call belongs to one attempt, and a path that
// forgets which attempt it is resolving for must fail to compile rather than
// send the last one's credential.
func (c *Client) ResolveSecrets(ctx context.Context, grant TaskGrant, names []string) (map[string]string, error) {
	raw, err := json.Marshal(map[string][]string{"names": names})
	if err != nil {
		return nil, err
	}
	resp, err := c.doWithGrant(ctx, http.MethodPost, "/api/v1/secrets/resolve", string(raw), grant)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hubclient: resolve secrets: %s", readErr(resp))
	}
	var out struct {
		Secrets map[string]string `json:"secrets"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return nil, fmt.Errorf("hubclient: resolve secrets: %w", err)
	}
	return out.Secrets, nil
}

// Connection is a reusable connector configuration (ADR-0034) as the hub
// serves it. Config keeps its {"$secret":...} references intact —
// substitution is runner-side.
type Connection struct {
	Connector string          `json:"connector"`
	Config    json.RawMessage `json:"config"`
}

// ResolveTaskConfig fetches, in ONE round trip, the connections a task's
// flow references plus every secret needed to run it — including the ones
// those connections themselves reference, which the runner cannot name
// until it has them. Two sequential calls would double hub latency on the
// request-reply and webhook paths (ADR-0035 §3).
//
// Callers must never log the returned secret map or wrap its contents into
// errors — names only.
//
// The grant (ADR-0055) is explicit and required: the hub answers 403 without
// one, and 403 for one that does not cover every name asked for.
func (c *Client) ResolveTaskConfig(ctx context.Context, grant TaskGrant, connections, secrets []string) (map[string]Connection, map[string]string, error) {
	raw, err := json.Marshal(map[string][]string{
		"connections": connections, "secrets": secrets,
	})
	if err != nil {
		return nil, nil, err
	}
	resp, err := c.doWithGrant(ctx, http.MethodPost, "/api/v1/task-config/resolve", string(raw), grant)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("hubclient: resolve task config: %s", readErr(resp))
	}
	var out struct {
		Connections map[string]Connection `json:"connections"`
		Secrets     map[string]string     `json:"secrets"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&out); err != nil {
		return nil, nil, fmt.Errorf("hubclient: resolve task config: %w", err)
	}
	return out.Connections, out.Secrets, nil
}

// ExecutionIntent is the hub's authorization for ONE non-queue execution
// (ADR-0055 §3): this runner, this flow, this published version, once.
type ExecutionIntent struct {
	ID          string `json:"id"`
	FlowName    string `json:"flow"`
	FlowVersion int    `json:"version"`
	Assignment  string `json:"assignment"`
}

// OpenExecutionIntent declares a non-queue execution to the hub and asks it to
// authorize it — a webhook, a gateway request, a direct POST, or a synchronous
// run (ADR-0016).
//
// The runner cannot authorize itself. It says which flow it is about to run
// and under which invocation id; the hub answers from what IT knows — whether
// a published version exists, and whether this hub currently exposes that flow
// to this runner as an enabled webhook or a matching gateway route. A flow
// this runner was never given is refused here, before any capability exists.
//
// The id is the runner's because it is the same id quoted to the caller on the
// accept path (ADR-0042 §3a): an intent is traceable to a request someone
// actually made, and declaring the same invocation twice is refused rather
// than authorized twice.
func (c *Client) OpenExecutionIntent(ctx context.Context, id, flowName string) (ExecutionIntent, error) {
	raw, err := json.Marshal(map[string]any{"id": id, "flow_name": flowName})
	if err != nil {
		return ExecutionIntent{}, err
	}
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/executions/intent", string(raw))
	if err != nil {
		return ExecutionIntent{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		return ExecutionIntent{}, fmt.Errorf("hubclient: execution intent for flow %q: %s", flowName, readErr(resp))
	}
	var in ExecutionIntent
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&in); err != nil {
		return ExecutionIntent{}, fmt.Errorf("hubclient: execution intent for flow %q: %w", flowName, err)
	}
	if in.ID == "" {
		return ExecutionIntent{}, fmt.Errorf("hubclient: execution intent for flow %q: hub returned an empty intent", flowName)
	}
	return in, nil
}

// RequestTaskGrant spends an execution intent and returns the capability that
// resolves that execution's secrets (ADR-0055 §3).
//
// It takes an INTENT, not a flow name. The flow, and the exact published
// version the grant is computed from, are the hub's decision recorded in the
// intent — a runner that could name its own flow here could mint authority for
// any flow in the tenant, including ones it was never given and drafts nobody
// published, which is precisely the hole this closed.
func (c *Client) RequestTaskGrant(ctx context.Context, intent ExecutionIntent, connections, secrets []string) (TaskGrant, error) {
	raw, err := json.Marshal(map[string]any{
		"execution_id": intent.ID, "secret_names": secrets, "connection_names": connections,
	})
	if err != nil {
		return TaskGrant{}, err
	}
	resp, err := c.do(ctx, http.MethodPost, "/api/v1/task-grants", string(raw))
	if err != nil {
		return TaskGrant{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		return TaskGrant{}, fmt.Errorf("hubclient: task grant for flow %q: %s", intent.FlowName, readErr(resp))
	}
	var g TaskGrant
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&g); err != nil {
		return TaskGrant{}, fmt.Errorf("hubclient: task grant for flow %q: %w", intent.FlowName, err)
	}
	if g.ID == "" || g.Token == "" {
		return TaskGrant{}, fmt.Errorf("hubclient: task grant for flow %q: hub returned an empty grant", intent.FlowName)
	}
	return g, nil
}

// WebhookConfig is a hub-authored hook the runner should serve: the name,
// the token hash to check, and the published flow document to run.
type WebhookConfig struct {
	Name      string          `json:"name"`
	TokenHash string          `json:"token_hash,omitempty"`
	Document  json.RawMessage `json:"document"`
}

// SyncWebhooks fetches the runner's webhook configs from the hub.
func (c *Client) SyncWebhooks(ctx context.Context) ([]WebhookConfig, error) {
	resp, err := c.do(ctx, http.MethodGet, "/api/v1/webhooks/sync", "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hubclient: sync webhooks: %s", readErr(resp))
	}
	var out struct {
		Webhooks []WebhookConfig `json:"webhooks"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&out); err != nil {
		return nil, fmt.Errorf("hubclient: sync webhooks: %w", err)
	}
	return out.Webhooks, nil
}

// SyncGateways fetches the gateway control-listener URLs this runner should be
// polling (ADR-0038 §4). The hub answers for the identity this client's
// credential proves, so there is nothing to send.
func (c *Client) SyncGateways(ctx context.Context) ([]Gateway, error) {
	resp, err := c.do(ctx, http.MethodGet, "/api/v1/gateways/sync", "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hubclient: sync gateways: %s", readErr(resp))
	}
	var out struct {
		Gateways []Gateway `json:"gateways"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return nil, fmt.Errorf("hubclient: sync gateways: %w", err)
	}
	gws := make([]Gateway, 0, len(out.Gateways))
	for _, g := range out.Gateways {
		// An entry the hub cannot fully identify is DROPPED, not polled
		// unpinned: the id is what the runner verifies the gateway's
		// certificate against, so an address without one could be answered by
		// any holder of a control-plane certificate.
		if g.URL != "" && g.ID != "" {
			gws = append(gws, g)
		}
	}
	return gws, nil
}

func (c *Client) do(ctx context.Context, method, path, body string) (*http.Response, error) {
	return c.doWithGrant(ctx, method, path, body, TaskGrant{})
}

// doWithGrant is do plus the ADR-0055 capability header. Separate from do
// rather than a variadic parameter on it: a variadic would let a resolve call
// compile with no grant, which is precisely the mistake this exists to make
// impossible.
func (c *Client) doWithGrant(ctx context.Context, method, path, body string, grant TaskGrant) (*http.Response, error) {
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return nil, err
	}
	if c.secret != "" {
		// Empty under mTLS (ADR-0044): the credential is the client
		// certificate the transport presents, and sending "Bearer " with
		// nothing after it would be a credential that cannot work, offered on
		// every request.
		req.Header.Set("Authorization", "Bearer "+c.secret)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if h := grant.header(); h != "" {
		req.Header.Set(taskGrantHeader, h)
	}
	return c.hc.Do(req)
}

// readErr extracts the hub's error envelope (ADR-0023:
// {"error":{status,code?,message}}) for diagnostics, falling back to the raw
// body for any non-envelope response.
func readErr(resp *http.Response) string {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var e struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &e) == nil && e.Error.Message != "" {
		if e.Error.Code != "" {
			return fmt.Sprintf("%d (%s): %s", resp.StatusCode, e.Error.Code, e.Error.Message)
		}
		return fmt.Sprintf("%d: %s", resp.StatusCode, e.Error.Message)
	}
	return fmt.Sprintf("%d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
}
