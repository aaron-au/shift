package store

import (
	"context"
	"time"
)

// User is an OIDC-provisioned human identity. (Issuer, Subject) is the
// stable key; email is informational.
type User struct {
	ID        string     `json:"id"`
	AccountID string     `json:"account_id"`
	Issuer    string     `json:"issuer"`
	Subject   string     `json:"subject"`
	Email     string     `json:"email,omitempty"`
	Name      string     `json:"display_name,omitempty"`
	Role      string     `json:"role"`
	Created   time.Time  `json:"created_at"`
	LastLogin *time.Time `json:"last_login_at,omitempty"`
}

// User provisioning and role administration live in grants.go (ADR-0054).
//
// UpsertUserByOIDC and SetUserRole USED to live here, and both are gone.
// UpsertUserByOIDC was the JIT-provisioning path that admitted any identity
// the IdP would verify at the users.role column default of 'admin'; it is
// replaced by ResolveGrant + UpsertUserForGrant, which write no row at all for
// an identity no grant admits. SetUserRole is replaced by PutGrant: a role
// edited on the user row would be silently overwritten by the grant at the
// next login, so the grant is the only place a role is authored.

// Users lists the account's provisioned identities, most recent login first.
// It is the audit view — who has actually logged in — as distinct from
// Grants, which is who MAY.
func (s *Store) Users(ctx context.Context) ([]User, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, account_id, issuer, subject, email, display_name, role, created_at, last_login_at
		   FROM users WHERE account_id = $1
		  ORDER BY last_login_at DESC NULLS LAST`, accountID(ctx))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.AccountID, &u.Issuer, &u.Subject, &u.Email,
			&u.Name, &u.Role, &u.Created, &u.LastLogin); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
