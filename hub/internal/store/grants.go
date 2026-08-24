package store

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aaron-au/shift/hub/internal/perm"
)

// Identity grants: the hub's membership list (ADR-0054 §2).
//
// Before this existed, `UpsertUserByOIDC` provisioned any identity the IdP
// would verify, at the users.role column default of 'admin'. Authentication
// was doing the work of authorization, and the two are different questions:
// the IdP says who someone is, and only the deployment can say whether that
// person may in.

// ErrNoGrant means the identity verified but nothing admits it. It is
// deliberately distinct from ErrUnauthorized (the credential was rejected):
// the caller renders both as an opaque failure, and the hub's own logs need to
// tell "bad token" apart from "good token, no membership" or an operator
// debugging a broken group mapping has nothing to go on.
var ErrNoGrant = errors.New("store: no grant for this identity")

// Grant matches an identity facet to a role.
type Grant struct {
	ID        string `json:"id"`
	AccountID string `json:"account_id"`
	Issuer    string `json:"issuer"`
	// Kind is "subject", "email" or "group".
	Kind      string `json:"match_kind"`
	Value     string `json:"match_value"`
	Role      string `json:"role"`
	CreatedBy string `json:"created_by,omitempty"`
}

// Grant match kinds, in the precedence order Resolve applies them.
const (
	GrantSubject = "subject"
	GrantEmail   = "email"
	GrantGroup   = "group"
)

// ResolveGrant finds the role a verified identity is admitted at, and the
// account it joins.
//
// It is one of the very few store methods that does NOT scope to the context's
// account, and cannot: a login does not know its account until a grant names
// one. Tenancy is established BY this lookup rather than before it.
//
// Precedence is subject, then verified email, then groups (ADR-0054 §2). The
// first KIND that matches wins outright — a subject grant is a statement about
// this exact person and must not be overridden by a group they happen to be
// in. Within the group kind the most privileged role wins, because the
// alternative is that adding someone to a second group silently takes access
// away.
//
// email must already have been checked as verified by the caller; pass "" if
// it was not. An unverified email is a claim about an address, not an
// identity.
func (s *Store) ResolveGrant(ctx context.Context, issuer, subject, email string, groups []string) (Grant, error) {
	if g, err := s.grantByFacet(ctx, issuer, GrantSubject, []string{subject}); err == nil {
		return g, nil
	} else if !errors.Is(err, ErrNoGrant) {
		return Grant{}, err
	}
	if email != "" {
		if g, err := s.grantByFacet(ctx, issuer, GrantEmail, []string{email}); err == nil {
			return g, nil
		} else if !errors.Is(err, ErrNoGrant) {
			return Grant{}, err
		}
	}
	if len(groups) > 0 {
		return s.grantByFacet(ctx, issuer, GrantGroup, groups)
	}
	return Grant{}, ErrNoGrant
}

// grantByFacet returns the most privileged grant matching any of values for
// one match kind.
func (s *Store) grantByFacet(ctx context.Context, issuer, kind string, values []string) (Grant, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, account_id, issuer, match_kind, match_value, role, created_by
		   FROM identity_grants
		  WHERE issuer = $1 AND match_kind = $2 AND match_value = ANY($3)`,
		issuer, kind, values)
	if err != nil {
		return Grant{}, fmt.Errorf("store: resolving grant: %w", err)
	}
	defer rows.Close()

	best, bestRank := Grant{}, -1
	for rows.Next() {
		var g Grant
		if err := rows.Scan(&g.ID, &g.AccountID, &g.Issuer, &g.Kind, &g.Value, &g.Role, &g.CreatedBy); err != nil {
			return Grant{}, err
		}
		// A role this hub does not know ranks below every known one and can
		// never win — a grant written by a NEWER hub must not be read as
		// something permissive by an older one.
		if r := perm.Rank(g.Role); r > bestRank {
			best, bestRank = g, r
		}
	}
	if err := rows.Err(); err != nil {
		return Grant{}, err
	}
	if bestRank < 0 {
		return Grant{}, ErrNoGrant
	}
	return best, nil
}

// PutGrant creates or updates a grant. The account comes from the context,
// so an administrator can only grant access to their own account.
func (s *Store) PutGrant(ctx context.Context, issuer, kind, value, role, createdBy string) (Grant, error) {
	if !perm.Valid(role) {
		return Grant{}, fmt.Errorf("store: unknown role %q", role)
	}
	switch kind {
	case GrantSubject, GrantEmail, GrantGroup:
	default:
		return Grant{}, fmt.Errorf("store: unknown match kind %q", kind)
	}
	if issuer == "" || value == "" {
		return Grant{}, errors.New("store: grant issuer and match value are required")
	}
	g := Grant{Issuer: issuer, Kind: kind, Value: value, Role: role, CreatedBy: createdBy}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO identity_grants (id, account_id, issuer, match_kind, match_value, role, created_by)
		 VALUES ($1,$2,$3,$4,$5,$6,$7)
		 ON CONFLICT (account_id, issuer, match_kind, match_value)
		 DO UPDATE SET role = $6, created_by = $7
		 RETURNING id, account_id`,
		newUUID(), accountID(ctx), issuer, kind, value, role, createdBy).Scan(&g.ID, &g.AccountID)
	if err != nil {
		return Grant{}, fmt.Errorf("store: writing grant: %w", err)
	}
	return g, nil
}

// Grants lists the account's grants, most recently created first.
func (s *Store) Grants(ctx context.Context) ([]Grant, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, account_id, issuer, match_kind, match_value, role, created_by
		   FROM identity_grants WHERE account_id = $1
		  ORDER BY created_at DESC`, accountID(ctx))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Grant
	for rows.Next() {
		var g Grant
		if err := rows.Scan(&g.ID, &g.AccountID, &g.Issuer, &g.Kind, &g.Value, &g.Role, &g.CreatedBy); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// DeleteGrant removes a grant by id within the context's account.
//
// Revoking a grant does NOT delete the user row it admitted. That is
// deliberate: the row is the audit trail of who has logged in, and the login
// path consults the GRANT, not the row, so an identity whose grant is gone is
// refused at the next request either way.
func (s *Store) DeleteGrant(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM identity_grants WHERE account_id = $1 AND id = $2`, accountID(ctx), id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SeedBootstrapAdmin creates the first admin grant from SHIFT_HUB_BOOTSTRAP_ADMIN
// and does nothing at all once ANY grant exists (ADR-0054 §3).
//
// The "only when empty" condition is what makes the variable safe to leave in
// a manifest forever: after the first boot it is inert, so it cannot be used
// to re-grant access to an identity an administrator has revoked.
//
// spec is either an email, or "issuer|subject" for an IdP that does not emit
// a usable email. issuer is the deployment's configured OIDC issuer.
//
// The count and the insert run in ONE transaction under advisory lock 823402.
// They used to be two statements, and an external review found the race: HA
// replicas all start at once (that is what "HA" means), and two configured
// with different specs could each observe an empty table and each seed an
// admin. The UNIQUE constraint does not catch it, because it keys on the
// match VALUE — two different identities collide on nothing. Identically
// configured replicas were always harmless; the point is that "only the first
// grant" is now a property the database enforces rather than one the caller
// hopes for.
func (s *Store) SeedBootstrapAdmin(ctx context.Context, issuer, spec string) (bool, error) {
	if spec == "" {
		return false, nil
	}
	kind, value := GrantEmail, spec
	if iss, sub, ok := strings.Cut(spec, "|"); ok {
		kind, issuer, value = GrantSubject, iss, sub
	}
	if issuer == "" || value == "" {
		return false, errors.New("store: bootstrap admin needs an issuer and a subject or email")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// A blocking xact lock, not try-lock: a replica that loses the race must
	// WAIT and then see the winner's row, because giving up would let it fall
	// through and seed a second admin — the exact outcome being prevented.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(823402)`); err != nil {
		return false, fmt.Errorf("store: bootstrap lock: %w", err)
	}
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM identity_grants`).Scan(&n); err != nil {
		return false, err
	}
	if n > 0 {
		return false, nil
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO identity_grants (id, account_id, issuer, match_kind, match_value, role, created_by)
		 VALUES ($1,$2,$3,$4,$5,$6,'bootstrap')`,
		newUUID(), DefaultAccountID, issuer, kind, value, perm.RoleAdmin); err != nil {
		return false, fmt.Errorf("store: seeding the bootstrap grant: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// UpsertUserForGrant records the human behind an admitted login.
//
// It replaces UpsertUserByOIDC's JIT provisioning: the account and role are
// the GRANT's, never a column default, and no row is written for an identity
// no grant admits — a valid-but-unauthorized token is exactly what an attacker
// with a tenant-wide IdP holds, and provisioning it would turn every such
// request into a database write.
func (s *Store) UpsertUserForGrant(ctx context.Context, g Grant, subject, email, name string) (User, error) {
	var u User
	err := s.pool.QueryRow(ctx,
		`INSERT INTO users (id, account_id, issuer, subject, email, display_name, role, last_login_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,now())
		 ON CONFLICT (issuer, subject)
		 DO UPDATE SET email = $5, display_name = $6, role = $7, account_id = $2, last_login_at = now()
		 RETURNING id, account_id, issuer, subject, email, display_name, role, created_at, last_login_at`,
		newUUID(), g.AccountID, g.Issuer, subject, email, name, g.Role).Scan(
		&u.ID, &u.AccountID, &u.Issuer, &u.Subject, &u.Email, &u.Name, &u.Role, &u.Created, &u.LastLogin)
	return u, err
}
