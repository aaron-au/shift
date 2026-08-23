package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/aaron-au/shift/pkg/flowdoc"
)

// Task grants: a runner may decrypt only the secrets its work references
// (ADR-0055).
//
// The endpoint this bounds — POST /api/v1/secrets/resolve — used to accept an
// arbitrary list of names bound to the caller's account and to nothing else,
// so one compromised runner read the whole tenant. A grant binds a resolve
// request to a specific task, attempt, runner and live lease, and to the exact
// names reachable from the document the hub handed that runner.

// ErrGrantDenied is the single answer to every failed grant check.
//
// Deliberately one error, for the same reason ErrTokenInvalid is: "wrong
// token" and "wrong runner" and "already consumed" are an oracle when told
// apart by the caller. The wrapped reason exists for the hub's own audit
// record and its tests — it carries names and states, never values, and the
// API collapses all of them to one 403.
var ErrGrantDenied = errors.New("store: task grant denied")

// grantTokenBytes is 256 bits, per ADR-0055 §1. Larger than the 192-bit
// runner secret because a grant token travels on every resolve request rather
// than being written once to a credential file.
const grantTokenBytes = 32

// IssuedGrant is a freshly minted capability. The token is returned once, at
// issue, and never again — only its SHA-256 is stored.
type IssuedGrant struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// GrantScope is what a grant authorizes, and what justifies it.
type GrantScope struct {
	RunnerID string
	// TaskID is empty for the non-queue grant of ADR-0055 §3 (webhook, direct
	// and synchronous executions never enter the queue, so they have no lease).
	TaskID      string
	Attempt     int
	FlowName    string
	Secrets     []string
	Connections []string
}

// GrantRequest is a resolve request presenting a grant: which grant, who is
// presenting it, and what it asks to resolve.
type GrantRequest struct {
	ID          string
	Token       string
	RunnerID    string
	Secrets     []string
	Connections []string
}

// GrantedNames is what a consumed grant authorized. The caller needs the full
// authorized set, not just an accept/reject: the task-config route folds in
// the secrets a connection itself references, and those must be checked
// against the same grant rather than trusted because a connection mentioned
// them.
type GrantedNames struct {
	TaskID      string
	FlowName    string
	Secrets     []string
	Connections []string
}

// querier is the slice of pgx that *pgxpool.Pool and pgx.Tx share. Grants are
// issued both from the pool (the non-queue path) and from inside the claim
// transaction (the queue path), and both must build the authorized set the
// same way — a second implementation is a second answer to "what may this
// runner read".
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// IssueTaskGrant mints a grant for scope, valid for ttl.
//
// The queue path does NOT call this: Claim issues inside its own transaction
// (issueTaskGrant below) so a lease and its grant commit together. This is the
// non-queue entry point (ADR-0055 §3).
func (s *Store) IssueTaskGrant(ctx context.Context, scope GrantScope, ttl time.Duration) (IssuedGrant, error) {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return issueTaskGrant(ctx, s.pool, accountID(ctx), scope, time.Now().Add(ttl))
}

// issueTaskGrant inserts one grant row under an explicit account and expiry.
//
// The expiry is passed in rather than computed here because the queue path
// must use the lease's own lease_expires_at, read back from the claim's
// RETURNING clause. Recomputing it from now() would produce a capability that
// outlives its lease by the round-trip time, and the live-lease check is the
// property doing most of the work.
func issueTaskGrant(ctx context.Context, q querier, account string, scope GrantScope, expires time.Time) (IssuedGrant, error) {
	var raw [grantTokenBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return IssuedGrant{}, fmt.Errorf("store: task grant token: %w", err)
	}
	token := hex.EncodeToString(raw[:])
	sum := sha256.Sum256([]byte(token))

	var taskID *string
	if scope.TaskID != "" {
		taskID = &scope.TaskID
	}
	id := newUUID()
	if _, err := q.Exec(ctx,
		`INSERT INTO task_grants
		   (id, account_id, token_hash, runner_id, task_id, attempt, flow_name,
		    secret_names, connection_names, expires_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		id, account, sum[:], scope.RunnerID, taskID, scope.Attempt, scope.FlowName,
		nonNil(scope.Secrets), nonNil(scope.Connections), expires); err != nil {
		return IssuedGrant{}, fmt.Errorf("store: issue task grant: %w", err)
	}
	return IssuedGrant{ID: id, Token: token}, nil
}

// ConsumeTaskGrant performs every ADR-0055 §2 check in one transaction and,
// only if all of them pass, marks the grant consumed.
//
// Order is load-bearing. The row is read FOR UPDATE and every check runs in
// Go against that snapshot before anything is written, so a grant is never
// spent by a request that was going to be refused — spending it would let an
// attacker with a stolen token burn the legitimate runner's one use and
// convert a read attempt into a denial of service.
func (s *Store) ConsumeTaskGrant(ctx context.Context, req GrantRequest) (GrantedNames, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return GrantedNames{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		account, runnerID, flowName string
		tokenHash                   []byte
		taskID                      *string
		secretNames, connNames      []string
		consumed                    *time.Time
		unexpired                   bool
	)
	err = tx.QueryRow(ctx,
		`SELECT account_id, token_hash, runner_id, task_id, flow_name,
		        secret_names, connection_names, consumed_at, expires_at > now()
		   FROM task_grants WHERE id = $1
		   FOR UPDATE`, req.ID).Scan(
		&account, &tokenHash, &runnerID, &taskID, &flowName,
		&secretNames, &connNames, &consumed, &unexpired)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return GrantedNames{}, fmt.Errorf("%w: no such grant", ErrGrantDenied)
	case IsMalformedID(err):
		// A client mistake, not a hub fault: the same 403 as any other bad
		// grant, rather than a 500 that sends an operator hunting a database.
		return GrantedNames{}, fmt.Errorf("%w: malformed grant id", ErrGrantDenied)
	case err != nil:
		return GrantedNames{}, err
	}

	// Token first, and in constant time. Everything below leaks nothing an
	// attacker does not already know (their own runner id, the names they
	// asked for), but the token is the secret, so it is compared the way a
	// secret is compared.
	want := sha256.Sum256([]byte(req.Token))
	if subtle.ConstantTimeCompare(tokenHash, want[:]) != 1 {
		return GrantedNames{}, fmt.Errorf("%w: token mismatch", ErrGrantDenied)
	}
	if consumed != nil {
		return GrantedNames{}, fmt.Errorf("%w: grant already consumed", ErrGrantDenied)
	}
	if !unexpired {
		return GrantedNames{}, fmt.Errorf("%w: grant expired", ErrGrantDenied)
	}
	// Tenancy, then identity. A grant is not bearer-transferable: a token
	// lifted off one runner must not work on another, or the whole exercise
	// reduces to "hold any runner credential and any grant token".
	if account != accountID(ctx) {
		return GrantedNames{}, fmt.Errorf("%w: account mismatch", ErrGrantDenied)
	}
	if runnerID != req.RunnerID {
		return GrantedNames{}, fmt.Errorf("%w: grant belongs to another runner", ErrGrantDenied)
	}

	// The live-lease check is what makes this more than a token. A runner
	// whose lease expired is already forbidden to report results (ADR-0009
	// zombie-result rejection); it is now equally forbidden to decrypt.
	if taskID != nil {
		var live bool
		err = tx.QueryRow(ctx,
			`SELECT EXISTS (
			   SELECT 1 FROM tasks
			    WHERE id = $1 AND account_id = $2 AND leased_by = $3
			      AND state = 'leased' AND lease_expires_at > now())`,
			*taskID, account, runnerID).Scan(&live)
		if err != nil {
			return GrantedNames{}, err
		}
		if !live {
			return GrantedNames{}, fmt.Errorf("%w: the task is no longer leased by this runner", ErrGrantDenied)
		}
	}

	if extra := notIn(req.Secrets, secretNames); len(extra) > 0 {
		return GrantedNames{}, fmt.Errorf("%w: secret(s) not referenced by this task: %s",
			ErrGrantDenied, strings.Join(extra, ", "))
	}
	if extra := notIn(req.Connections, connNames); len(extra) > 0 {
		return GrantedNames{}, fmt.Errorf("%w: connection(s) not referenced by this task: %s",
			ErrGrantDenied, strings.Join(extra, ", "))
	}

	// Single use. The WHERE clause repeats the unconsumed check so the write
	// itself is the arbiter under concurrency, not the read above.
	tag, err := tx.Exec(ctx,
		`UPDATE task_grants SET consumed_at = now() WHERE id = $1 AND consumed_at IS NULL`, req.ID)
	if err != nil {
		return GrantedNames{}, err
	}
	if tag.RowsAffected() == 0 {
		return GrantedNames{}, fmt.Errorf("%w: grant already consumed", ErrGrantDenied)
	}
	out := GrantedNames{FlowName: flowName, Secrets: secretNames, Connections: connNames}
	if taskID != nil {
		out.TaskID = *taskID
	}
	return out, tx.Commit(ctx)
}

// SweepTaskGrants deletes expired and consumed grants. It returns how many it
// removed.
//
// Account-agnostic on purpose, like SweepExecutionStatus: this is maintenance
// over the whole table, run by the hub rather than on behalf of a caller. A
// consumed grant is kept for a grace period so an operator investigating a
// refusal can still see the row that refused; an expired one is dead the
// moment it expires and has nothing left to explain.
func (s *Store) SweepTaskGrants(ctx context.Context, grace time.Duration) (int64, error) {
	if grace <= 0 {
		grace = ConsumedGrace
	}
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM task_grants
		  WHERE (consumed_at IS NOT NULL AND consumed_at < now() - $1::interval)
		     OR expires_at < now()`,
		fmt.Sprintf("%d seconds", int64(grace.Seconds())))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// documentGrantScope computes the names reachable from one flow document: its
// own {"$secret":…} references and the connections it uses, PLUS the secret
// references inside those connections.
//
// The transitive step is not an optimisation. Merging a connection can
// introduce a reference the document never carried (ADR-0034), so a grant that
// stopped at the document would refuse every flow that uses a connection with
// a credential in it — which is most of them.
//
// A document that no longer parses yields an empty scope rather than an error.
// The task is going to fail at the runner with "invalid flow document"; making
// the CLAIM fail instead would take the whole queue down for one bad row.
func documentGrantScope(ctx context.Context, q querier, account string, raw []byte) (secrets, connections []string, err error) {
	doc, err := flowdoc.Parse(raw)
	if err != nil {
		//nolint:nilerr // deliberate: an unparseable document authorizes nothing and fails at the runner
		return nil, nil, nil
	}
	refs, err := doc.SecretRefs()
	if err != nil {
		//nolint:nilerr // same reasoning: a malformed reference authorizes nothing
		return nil, nil, nil
	}
	connections = doc.Connections()
	inner, err := connectionSecretRefs(ctx, q, account, connections)
	if err != nil {
		return nil, nil, err
	}
	return dedupe(append(refs, inner...)), dedupe(connections), nil
}

// connectionSecretRefs collects the {"$secret":…} references inside the named
// connections. A name with no stored connection contributes nothing — the
// resolve call will fail on it with a clear "unknown connection", which is a
// better error than a grant that silently authorized less.
func connectionSecretRefs(ctx context.Context, q querier, account string, names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx,
		`SELECT config FROM connections WHERE account_id = $1 AND name = ANY($2)`,
		account, names)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var cfg []byte
		if err := rows.Scan(&cfg); err != nil {
			return nil, err
		}
		refs, err := flowdoc.ConfigSecretRefs(cfg)
		if err != nil {
			// An unparseable connection config authorizes nothing extra. It
			// cannot be merged either, so the run fails downstream with a
			// message that names the connection.
			continue
		}
		out = append(out, refs...)
	}
	return out, rows.Err()
}

// ConnectionSecretRefs reports the {"$secret":…} names inside the named
// connections.
//
// The non-queue grant needs it for the same reason Claim does: a runner cannot
// name a connection's own credential until it HAS the connection, so a grant
// covering only what the runner asked for would refuse the one-round-trip
// bootstrap that exists precisely to avoid asking twice (ADR-0035 §3). The
// caller has already established that the connections are in scope.
func (s *Store) ConnectionSecretRefs(ctx context.Context, names []string) ([]string, error) {
	refs, err := connectionSecretRefs(ctx, s.pool, accountID(ctx), names)
	if err != nil {
		return nil, err
	}
	return dedupe(refs), nil
}

// FlowGrantScope is the authorized set for a NON-QUEUE execution (ADR-0055
// §3): the union of the references appearing in any stored version of the
// named flow, plus the secrets inside the connections those versions use.
//
// ANY stored version, not only the published one. The studio's run-now and the
// runner-direct execute/run paths deliberately execute DRAFT versions — that
// is what "try this before publishing it" means, and store.Enqueue accepts an
// explicit draft version for exactly that reason. Restricting to the published
// version would break authoring on the most common path in the product while
// closing nothing: every version under this name was written by a human who
// could already read and edit the published one.
//
// What it does NOT do is take the runner's word for it. The hub authorizes
// against a document it holds, so a document handed straight to a runner's
// control API cannot name a secret no stored version of that flow references.
func (s *Store) FlowGrantScope(ctx context.Context, flowName string) (secrets, connections []string, err error) {
	rows, err := s.pool.Query(ctx,
		`SELECT fv.document
		   FROM flow_versions fv
		   JOIN flows f ON f.id = fv.flow_id
		  WHERE f.account_id = $1 AND f.name = $2`,
		accountID(ctx), flowName)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var docs [][]byte
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, nil, err
		}
		docs = append(docs, raw)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(docs) == 0 {
		return nil, nil, ErrNotFound
	}
	for _, raw := range docs {
		s2, c2, err := documentGrantScope(ctx, s.pool, accountID(ctx), raw)
		if err != nil {
			return nil, nil, err
		}
		secrets = append(secrets, s2...)
		connections = append(connections, c2...)
	}
	return dedupe(secrets), dedupe(connections), nil
}

// notIn returns the requested names absent from granted.
func notIn(want, granted []string) []string {
	if len(want) == 0 {
		return nil
	}
	ok := make(map[string]bool, len(granted))
	for _, n := range granted {
		ok[n] = true
	}
	var extra []string
	for _, n := range want {
		if !ok[n] {
			extra = append(extra, n)
		}
	}
	return dedupe(extra)
}

func dedupe(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// nonNil keeps a nil slice out of a NOT NULL TEXT[] column.
func nonNil(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}
