// Package oidcauth verifies bearer JWTs against any OIDC-compliant IdP
// via issuer discovery and JWKS signature validation (go-oidc). The hub
// implements the protocol, not a provider: Dex, Auth0, Entra, Keycloak
// all plug in through two config values.
package oidcauth

import (
	"context"
	"errors"
	"fmt"

	"github.com/coreos/go-oidc/v3/oidc"
)

// Config identifies the IdP and this hub's client registration.
type Config struct {
	IssuerURL string // SHIFT_HUB_OIDC_ISSUER
	ClientID  string // SHIFT_HUB_OIDC_CLIENT_ID — enforced as the token audience

	// GroupsClaim names the claim carrying the caller's groups, for the
	// group-mapped grants of ADR-0054 §2. Configurable because IdPs disagree
	// and there is no standard: Entra emits `groups` of object ids, Keycloak
	// and Dex emit names, Auth0 emits whatever a rule authored, and several
	// deployments namespace it. Empty means the default below.
	GroupsClaim string // SHIFT_HUB_OIDC_GROUPS_CLAIM
}

// DefaultGroupsClaim is what most IdPs use when nothing says otherwise.
const DefaultGroupsClaim = "groups"

// Identity is the verified subject of a token.
type Identity struct {
	Issuer        string
	Subject       string
	Email         string
	EmailVerified bool
	Name          string

	// Groups is the groups claim, empty when the IdP does not emit one or
	// emits it in a shape this cannot read. It is an INPUT to authorization,
	// never authorization itself — a token that carries no groups simply
	// matches no group grant.
	Groups []string
}

// Verifier validates raw bearer tokens.
type Verifier struct {
	issuer      string
	groupsClaim string
	verifier    *oidc.IDTokenVerifier
}

// New discovers the issuer (network call) and prepares JWKS validation.
// JWKS keys are cached and refetched on unknown-kid, so IdP key
// rotation needs no hub restart.
func New(ctx context.Context, cfg Config) (*Verifier, error) {
	if cfg.IssuerURL == "" || cfg.ClientID == "" {
		return nil, errors.New("oidcauth: issuer URL and client ID are both required")
	}
	provider, err := oidc.NewProvider(ctx, cfg.IssuerURL)
	if err != nil {
		return nil, fmt.Errorf("oidcauth: discovering %s: %w", cfg.IssuerURL, err)
	}
	return &Verifier{
		issuer:      cfg.IssuerURL,
		groupsClaim: groupsClaim(cfg.GroupsClaim),
		verifier:    provider.Verifier(&oidc.Config{ClientID: cfg.ClientID}),
	}, nil
}

// groupsClaim applies the default for an unset claim name.
func groupsClaim(configured string) string {
	if configured == "" {
		return DefaultGroupsClaim
	}
	return configured
}

// Issuer is the configured IdP. Grants are keyed by issuer (ADR-0054 §2), and
// an administrator writing one almost always means "this hub's IdP" — so the
// grant API defaults to this rather than making them retype a URL that, typed
// wrong, produces a grant which silently never matches.
func (v *Verifier) Issuer() string { return v.issuer }

// Verify validates signature, issuer, audience, and expiry, and returns
// the token's identity claims.
func (v *Verifier) Verify(ctx context.Context, rawToken string) (Identity, error) {
	tok, err := v.verifier.Verify(ctx, rawToken)
	if err != nil {
		return Identity{}, fmt.Errorf("oidcauth: %w", err)
	}
	var claims struct {
		Email         string `json:"email"`
		EmailVerified bool   `json:"email_verified"`
		Name          string `json:"name"`
	}
	if err := tok.Claims(&claims); err != nil {
		return Identity{}, fmt.Errorf("oidcauth: decoding claims: %w", err)
	}
	// The groups claim is decoded SEPARATELY and its failure is not fatal.
	// Its name is deployment configuration, its shape is whatever the IdP
	// chose, and a token that simply has no groups is entirely normal — so a
	// decode failure means "matches no group grant", not "reject this login".
	// A subject or email grant must keep working regardless.
	var raw map[string]any
	groups := []string{}
	if err := tok.Claims(&raw); err == nil {
		groups = stringList(raw[v.groupsClaim])
	}
	return Identity{
		Issuer:        tok.Issuer,
		Subject:       tok.Subject,
		Email:         claims.Email,
		EmailVerified: claims.EmailVerified,
		Name:          claims.Name,
		Groups:        groups,
	}, nil
}

// stringList reads a groups claim that may be a JSON array of strings, or a
// single string. Both are seen in the wild; anything else yields nothing,
// because a group whose name we had to guess at is not a group we should
// authorize on.
func stringList(v any) []string {
	switch t := v.(type) {
	case []any:
		out := make([]string, 0, len(t))
		for _, e := range t {
			if s, ok := e.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case string:
		if t == "" {
			return nil
		}
		return []string{t}
	default:
		return nil
	}
}
