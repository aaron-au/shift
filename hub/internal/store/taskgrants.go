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
	TaskID  string
	Attempt int
	// IntentID is the execution intent that funded a NON-QUEUE grant, and is
	// empty for a queued one. It is what makes "which execution, of which
	// version, on which runner" answerable from the capability itself rather
	// than reconstructed from whatever is published at the time of asking.
	IntentID string
	// FlowVersion is the version whose document the authorized set was computed
	// from. 0 for a queued grant, whose task row already records its own.
	FlowVersion int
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

// There is deliberately NO exported "issue a grant for this scope" method.
//
// Both issue sites are transactions that first establish an assignment the hub
// made: Claim, which leases the task (queue path), and IssueGrantForIntent,
// which spends an execution intent (non-queue path, ADR-0055 §3). An exported
// primitive taking a caller-supplied scope is exactly what the 2026-08-23
// review found — a way to mint authority from an assertion — so it is not
// available to be called again by accident.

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

	var taskID, intentID *string
	if scope.TaskID != "" {
		taskID = &scope.TaskID
	}
	if scope.IntentID != "" {
		intentID = &scope.IntentID
	}
	id := newUUID()
	if _, err := q.Exec(ctx,
		`INSERT INTO task_grants
		   (id, account_id, token_hash, runner_id, task_id, attempt, intent_id,
		    flow_name, flow_version, secret_names, connection_names, expires_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
		id, account, sum[:], scope.RunnerID, taskID, scope.Attempt, intentID,
		scope.FlowName, scope.FlowVersion,
		nonNil(scope.Secrets), nonNil(scope.Connections), expires); err != nil {
		return IssuedGrant{}, fmt.Errorf("store: issue task grant: %w", err)
	}
	return IssuedGrant{ID: id, Token: token}, nil
}

// GrantedResolve is a verified resolve request: what the grant authorizes, the
// connections it asked for, and the complete set of secret names about to be
// decrypted — the request's own plus the ones those connections themselves
// carry, which the runner cannot name until it has them (ADR-0034).
type GrantedResolve struct {
	GrantedNames
	Connections []Connection
	// SecretNames is the folded, already-checked set. Names only; a value
	// never enters this package.
	SecretNames []string
}

// MissingConnectionsError names requested connections with no stored row. It
// is a distinct type because it is a 404 and not a refusal: the grant was
// good, the connection is gone.
type MissingConnectionsError struct{ Names []string }

func (e *MissingConnectionsError) Error() string {
	return "store: unknown connection(s): " + strings.Join(e.Names, ", ")
}

// ConnectionConfigError reports a stored connection whose config no longer
// parses. Names the connection, never its contents.
type ConnectionConfigError struct {
	Name string
	Err  error
}

func (e *ConnectionConfigError) Error() string {
	return fmt.Sprintf("store: connection %q: %v", e.Name, e.Err)
}
func (e *ConnectionConfigError) Unwrap() error { return e.Err }

// ConsumeTaskGrant verifies a grant and spends it, authorizing nothing else.
// It is ResolveUnderGrant with no work in between.
func (s *Store) ConsumeTaskGrant(ctx context.Context, req GrantRequest) (GrantedNames, error) {
	res, err := s.ResolveUnderGrant(ctx, req, nil)
	if err != nil {
		return GrantedNames{}, err
	}
	return res.GrantedNames, nil
}

// ResolveUnderGrant runs a whole resolve under one grant and spends the grant
// LAST — only once a complete answer is in hand.
//
// The order is the fix for the second half of the 2026-08-23 review. The first
// implementation committed consumed_at and only then did the real work: load
// the connections, fold in their secret references, check those against the
// grant, decrypt. A connection deleted mid-flight, a KEK provider having a bad
// minute, or a plain database blip therefore spent the runner's ONE use on a
// request that returned nothing. It failed closed, so it never widened access
// — it just made an ordinary operational error unrecoverable, and the code
// comment claiming consumption happened after "every check" was wrong.
//
// Now: verify, load, fold, re-check, hand the names to decrypt, and only then
// consume. A failure anywhere before the last step leaves the grant unspent
// and the runner free to retry under the same still-live lease.
//
// Two transactions rather than one, deliberately. Decryption goes through
// kek.Provider, which is pluggable and may be a remote KMS (ADR-0010); holding
// a row lock across a network call to somebody else's service is how a slow
// dependency becomes a stalled hub. So the checks run in a read-only snapshot,
// decrypt happens with no transaction open, and the consume re-runs EVERY
// check — token, account, runner, expiry, live lease, and the folded name set
// — before the conditional UPDATE that is the actual single-use arbiter. Two
// concurrent requests both reach the UPDATE; exactly one wins, and the loser's
// values are discarded unread.
//
// decrypt may be nil, for a route that resolves no secrets.
func (s *Store) ResolveUnderGrant(ctx context.Context, req GrantRequest, decrypt func(*GrantedResolve) error) (*GrantedResolve, error) {
	res, err := s.verifyGrant(ctx, req, decrypt != nil)
	if err != nil {
		return nil, err
	}
	if decrypt != nil {
		if err := decrypt(res); err != nil {
			return nil, err
		}
	}
	// The commit re-checks the FOLDED set, not just the names the request
	// carried: a connection edited between the two phases could have grown a
	// reference the grant never covered, and the whole point of checking is
	// that the answer is true at the moment it is handed over.
	spend := req
	spend.Secrets = res.SecretNames
	if err := s.commitGrant(ctx, spend); err != nil {
		return nil, err
	}
	return res, nil
}

// verifyGrant runs every ADR-0055 §2 check against one consistent snapshot and
// writes nothing. fold adds the secrets the requested connections themselves
// reference, which is wanted only when something is about to be decrypted.
func (s *Store) verifyGrant(ctx context.Context, req GrantRequest, fold bool) (*GrantedResolve, error) {
	// READ ONLY is not decoration: it is the compiler for "this phase spends
	// nothing". A stray write added here later fails against the database
	// rather than silently reintroducing consume-first.
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	granted, err := checkGrant(ctx, tx, accountID(ctx), req, false)
	if err != nil {
		return nil, err
	}
	res := &GrantedResolve{GrantedNames: granted, SecretNames: dedupe(req.Secrets)}

	if len(req.Connections) > 0 {
		conns, err := queryConnectionsIn(ctx, tx, accountID(ctx), req.Connections)
		if err != nil {
			return nil, err
		}
		if missing := missingNames(req.Connections, conns); len(missing) > 0 {
			return nil, &MissingConnectionsError{Names: missing}
		}
		res.Connections = conns
	}
	if fold {
		names := append([]string{}, req.Secrets...)
		for _, c := range res.Connections {
			refs, err := flowdoc.ConfigSecretRefs(c.Config)
			if err != nil {
				return nil, &ConnectionConfigError{Name: c.Name, Err: err}
			}
			names = append(names, refs...)
		}
		res.SecretNames = dedupe(names)
		// The folded names were never in the request, so the check above did
		// not see them — and they are about to be decrypted, so they get the
		// same rule. Under normal operation every one is already inside the
		// grant, which was computed transitively at issue; one that is not
		// means the connection changed since, and resolving it would hand back
		// a secret this execution was never authorized for.
		if extra := notIn(res.SecretNames, granted.Secrets); len(extra) > 0 {
			return nil, fmt.Errorf("%w: connection(s) reference secret(s) outside this grant: %s",
				ErrGrantDenied, strings.Join(extra, ", "))
		}
	}
	return res, nil
}

// commitGrant re-verifies and spends. The conditional UPDATE is the single-use
// arbiter — the read above informs the error message, the write decides.
func (s *Store) commitGrant(ctx context.Context, req GrantRequest) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := checkGrant(ctx, tx, accountID(ctx), req, true); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx,
		`UPDATE task_grants SET consumed_at = now() WHERE id = $1 AND consumed_at IS NULL`, req.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: grant already consumed", ErrGrantDenied)
	}
	return tx.Commit(ctx)
}

// checkGrant is the single implementation of "may this request have these
// names". It runs identically in the verify phase and again in the commit
// phase; a second implementation would be a second answer to the question the
// whole ADR exists to answer once.
func checkGrant(ctx context.Context, q querier, account string, req GrantRequest, forUpdate bool) (GrantedNames, error) {
	sql := `SELECT account_id, token_hash, runner_id, task_id, flow_name,
	               secret_names, connection_names, consumed_at, expires_at > now()
	          FROM task_grants WHERE id = $1`
	if forUpdate {
		sql += ` FOR UPDATE`
	}
	var (
		grantAccount, runnerID, flowName string
		tokenHash                        []byte
		taskID                           *string
		secretNames, connNames           []string
		consumed                         *time.Time
		unexpired                        bool
	)
	err := q.QueryRow(ctx, sql, req.ID).Scan(
		&grantAccount, &tokenHash, &runnerID, &taskID, &flowName,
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
	if grantAccount != account {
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
		err = q.QueryRow(ctx,
			`SELECT EXISTS (
			   SELECT 1 FROM tasks
			    WHERE id = $1 AND account_id = $2 AND leased_by = $3
			      AND state = 'leased' AND lease_expires_at > now())`,
			*taskID, grantAccount, runnerID).Scan(&live)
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

	out := GrantedNames{FlowName: flowName, Secrets: secretNames, Connections: connNames}
	if taskID != nil {
		out.TaskID = *taskID
	}
	return out, nil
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

// There is deliberately NO "scope for this flow name" query any more.
//
// FlowGrantScope used to answer exactly that, as the union of the references
// in EVERY stored version of a named flow, and it was the second half of the
// 2026-08-23 finding. It admitted drafts, so a developer with flows:write
// could add a reference to an unpublished version and hand every runner in the
// tenant authority over that secret; and it answered for any name a runner
// cared to type, so it proved possession of a name rather than assignment of
// work. The non-queue path now goes through an execution intent
// (execution_intents.go), which pins ONE published version chosen by the hub.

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
