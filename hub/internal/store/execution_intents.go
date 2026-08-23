package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Execution intents: the assignment a non-queue execution never had
// (ADR-0055 §3).
//
// A lease is an assignment — the hub picked the task, the version and the
// runner in one transaction, and the queued grant hangs off that. Webhook,
// gateway, direct and synchronous executions have no lease, and the first cut
// of ADR-0055 substituted the runner's own word for one: it accepted a
// runner-supplied flow name and authorized it against the union of every
// stored version under that name. That proved "some document mentions this
// reference"; it was read as "this runner is executing that document now".
//
// An intent is the missing statement, made by the hub, from facts the hub
// owns: this runner, this flow, this PUBLISHED version, once, briefly.

// ErrIntentDenied is the single answer to every failed intent check, for the
// same reason ErrGrantDenied is: told apart, "no such flow", "not published"
// and "not assigned to you" map out a tenant one request at a time. The
// wrapped reason is for the hub's audit row and its tests.
var ErrIntentDenied = errors.New("store: execution intent denied")

// IntentTTL bounds an intent. It covers the gap between "I am about to run
// this" and "I have my grant" — one round trip — and nothing longer, because
// anything longer is the standing authorization this replaces.
const IntentTTL = 2 * time.Minute

// Assignment names the exposure that justified an intent. It is recorded
// because removing the exposure is the remediation, so an operator reading an
// audit trail needs to know which one it was.
const (
	AssignmentWebhook = "webhook"
	AssignmentGateway = "gateway"
)

// ExecutionIntent is one authorized non-queue execution.
type ExecutionIntent struct {
	ID          string    `json:"id"`
	FlowName    string    `json:"flow"`
	FlowVersion int       `json:"version"`
	Assignment  string    `json:"assignment"`
	ExpiresAt   time.Time `json:"expires_at"`
}

// OpenExecutionIntent authorizes ONE non-queue execution of flowName by
// runnerID, under the invocation id the runner minted.
//
// The id is the runner's because it is the same id the caller was quoted on
// the accept path (ADR-0042 §3a), which is what makes an intent traceable to a
// request someone actually made. It is the PRIMARY KEY, so declaring the same
// invocation twice is a conflict rather than a second authorization — a
// captured intent-open cannot be replayed into a fresh capability.
//
// Everything else is the hub's. The flow must have a published version and
// must currently be EXPOSED to runners; a draft, or a flow nobody can trigger,
// authorizes nothing no matter who asks.
func (s *Store) OpenExecutionIntent(ctx context.Context, runnerID, id, flowName string) (ExecutionIntent, error) {
	account := accountID(ctx)

	var (
		flowID     string
		version    int
		assignment string
	)
	// One statement, because the three facts must agree with each other: the
	// version pinned into the intent has to be the version the exposure serves,
	// and reading them separately would let a publish land between the two
	// reads and pin a version nothing was ever routed to.
	//
	// jsonb @> is containment: the runner's hub-asserted labels must contain
	// the route's selector, and an empty selector is contained by everything,
	// which is exactly the documented "empty matches any runner" (ADR-0038 §5).
	// The labels come from the runners row and never from the request — a
	// runner that could state what it IS could place itself into a trust tier.
	err := s.pool.QueryRow(ctx,
		`SELECT f.id, f.published_version,
		        CASE WHEN EXISTS (
		               SELECT 1 FROM webhooks w
		                WHERE w.account_id = f.account_id AND w.flow_name = f.name AND w.enabled)
		             THEN $4 ELSE $5 END
		   FROM flows f
		  WHERE f.account_id = $1 AND f.name = $2 AND f.published_version > 0
		    AND (
		      EXISTS (SELECT 1 FROM webhooks w
		               WHERE w.account_id = f.account_id AND w.flow_name = f.name AND w.enabled)
		      OR EXISTS (SELECT 1 FROM gateway_routes gr
		                  JOIN runners r ON r.id = $3
		                 WHERE gr.account_id = f.account_id AND gr.flow = f.name
		                   AND r.account_id = f.account_id
		                   AND r.labels @> gr.selector)
		    )`,
		account, flowName, runnerID, AssignmentWebhook, AssignmentGateway).
		Scan(&flowID, &version, &assignment)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// Unknown flow, unpublished flow and unexposed flow are ONE answer.
		// Distinguishing them would let a compromised runner enumerate the
		// tenant's flows, which is the map an attacker wants before choosing a
		// target.
		return ExecutionIntent{}, fmt.Errorf(
			"%w: no published flow named %q is assigned to this runner", ErrIntentDenied, flowName)
	case IsMalformedID(err):
		return ExecutionIntent{}, fmt.Errorf("%w: malformed runner id", ErrIntentDenied)
	case err != nil:
		return ExecutionIntent{}, err
	}

	in := ExecutionIntent{
		ID: id, FlowName: flowName, FlowVersion: version,
		Assignment: assignment, ExpiresAt: time.Now().Add(IntentTTL),
	}
	_, err = s.pool.Exec(ctx,
		`INSERT INTO execution_intents
		   (id, account_id, runner_id, flow_id, flow_name, flow_version, assignment, expires_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7, now() + make_interval(secs => $8))`,
		id, account, runnerID, flowID, flowName, version, assignment, IntentTTL.Seconds())
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg) && pg.Code == "23505":
		// The invocation id is taken. Refused rather than overwritten: two
		// executions sharing one intent would mean the second spends an
		// authorization issued for the first.
		return ExecutionIntent{}, fmt.Errorf("%w: invocation id already declared", ErrIntentDenied)
	case IsMalformedID(err):
		return ExecutionIntent{}, fmt.Errorf("%w: malformed invocation id", ErrIntentDenied)
	case err != nil:
		return ExecutionIntent{}, fmt.Errorf("store: open execution intent: %w", err)
	}
	return in, nil
}

// IssueGrantForIntent spends an intent and returns the grant it funds.
//
// One transaction, and the intent is the ONLY input that says what may be
// authorized: the caller supplies names, the intent supplies the flow version
// those names are checked against, and a name outside that one version's
// references is refused. There is no path here that takes a flow name from the
// request, which is the point — that path was the vulnerability.
//
// The grant expires with the intent for the same reason a queued grant expires
// with its lease: a capability that outlives the thing justifying it is a
// standing key.
func (s *Store) IssueGrantForIntent(ctx context.Context, intentID, runnerID string, secrets, connections []string) (IssuedGrant, error) {
	account := accountID(ctx)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return IssuedGrant{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		inAccount, inRunner, flowID, flowName string
		version                               int
		consumed                              *time.Time
		expires                               time.Time
		unexpired                             bool
	)
	err = tx.QueryRow(ctx,
		`SELECT account_id, runner_id, flow_id, flow_name, flow_version,
		        consumed_at, expires_at, expires_at > now()
		   FROM execution_intents WHERE id = $1 FOR UPDATE`, intentID).
		Scan(&inAccount, &inRunner, &flowID, &flowName, &version, &consumed, &expires, &unexpired)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return IssuedGrant{}, fmt.Errorf("%w: no such intent", ErrIntentDenied)
	case IsMalformedID(err):
		return IssuedGrant{}, fmt.Errorf("%w: malformed intent id", ErrIntentDenied)
	case err != nil:
		return IssuedGrant{}, err
	}
	if inAccount != account {
		return IssuedGrant{}, fmt.Errorf("%w: intent belongs to another account", ErrIntentDenied)
	}
	// An intent is not bearer-transferable. It carries no token because it is
	// not a secret — the id is quoted to a caller — so runner identity, proved
	// by the credential on the request, is the whole of its ownership.
	if inRunner != runnerID {
		return IssuedGrant{}, fmt.Errorf("%w: intent belongs to another runner", ErrIntentDenied)
	}
	if consumed != nil {
		return IssuedGrant{}, fmt.Errorf("%w: intent already consumed", ErrIntentDenied)
	}
	if !unexpired {
		return IssuedGrant{}, fmt.Errorf("%w: intent expired", ErrIntentDenied)
	}

	// The authorized ceiling: ONE version's document, never a union across
	// versions. A reference that exists only in a draft is unreachable from
	// here, which is what stops flows:write from being secrets:read.
	var doc []byte
	if err := tx.QueryRow(ctx,
		`SELECT document FROM flow_versions WHERE flow_id = $1 AND version = $2`,
		flowID, version).Scan(&doc); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return IssuedGrant{}, fmt.Errorf("%w: the intent's flow version no longer exists", ErrIntentDenied)
		}
		return IssuedGrant{}, err
	}
	scopeSecrets, scopeConns, err := documentGrantScope(ctx, tx, account, doc)
	if err != nil {
		return IssuedGrant{}, err
	}

	// The transitive step, as at every other issue site: a runner cannot name a
	// connection's own credential until it HAS the connection, and making it
	// ask twice is the round trip ADR-0035 §3 removed. These are inside the
	// ceiling by construction — documentGrantScope walked the same connections.
	inner, err := connectionSecretRefs(ctx, tx, account, connections)
	if err != nil {
		return IssuedGrant{}, err
	}
	wantSecrets := dedupe(append(append([]string{}, secrets...), inner...))

	if extra := notIn(wantSecrets, scopeSecrets); len(extra) > 0 {
		return IssuedGrant{}, fmt.Errorf("%w: version %d of flow %q references no secret(s): %s",
			ErrIntentDenied, version, flowName, strings.Join(extra, ", "))
	}
	if extra := notIn(connections, scopeConns); len(extra) > 0 {
		return IssuedGrant{}, fmt.Errorf("%w: version %d of flow %q references no connection(s): %s",
			ErrIntentDenied, version, flowName, strings.Join(extra, ", "))
	}

	grant, err := issueTaskGrant(ctx, tx, account, GrantScope{
		RunnerID:    runnerID,
		FlowName:    flowName,
		FlowVersion: version,
		IntentID:    intentID,
		Secrets:     wantSecrets,
		Connections: dedupe(connections),
	}, expires)
	if err != nil {
		return IssuedGrant{}, err
	}

	// Single use, decided by the WRITE rather than by the read above, so two
	// concurrent requests cannot both pass the consumed check and both mint.
	tag, err := tx.Exec(ctx,
		`UPDATE execution_intents SET consumed_at = now() WHERE id = $1 AND consumed_at IS NULL`, intentID)
	if err != nil {
		return IssuedGrant{}, err
	}
	if tag.RowsAffected() == 0 {
		return IssuedGrant{}, fmt.Errorf("%w: intent already consumed", ErrIntentDenied)
	}
	return grant, tx.Commit(ctx)
}

// SweepExecutionIntents deletes spent and expired intents, returning how many
// it removed. Account-agnostic like the other sweeps: maintenance over the
// whole table, run by the hub rather than on behalf of a caller.
func (s *Store) SweepExecutionIntents(ctx context.Context, grace time.Duration) (int64, error) {
	if grace <= 0 {
		grace = ConsumedGrace
	}
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM execution_intents
		  WHERE (consumed_at IS NOT NULL AND consumed_at < now() - $1::interval)
		     OR expires_at < now() - $1::interval`,
		fmt.Sprintf("%d seconds", int64(grace.Seconds())))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
