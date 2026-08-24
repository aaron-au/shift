package api_test

import (
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aaron-au/shift/hub/internal/api"
	"github.com/aaron-au/shift/hub/internal/kek"
	"github.com/aaron-au/shift/hub/internal/oidcauth"
	"github.com/aaron-au/shift/hub/internal/oidcauth/oidctest"
	"github.com/aaron-au/shift/hub/internal/perm"
	"github.com/aaron-au/shift/hub/internal/pgtest"
	"github.com/aaron-au/shift/hub/internal/secrets"
	"github.com/aaron-au/shift/hub/internal/store"
)

// newOIDCServer builds a hub API with OIDC + secrets enabled (and the
// break-glass token retained).
func newOIDCServer(t *testing.T) (*httptest.Server, *oidctest.IdP, *store.Store) {
	t.Helper()
	st, err := store.Open(t.Context(), pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	idp := oidctest.New(t, "shift-hub")
	verifier, err := oidcauth.New(t.Context(), oidcauth.Config{
		IssuerURL: idp.Issuer(), ClientID: "shift-hub",
	})
	if err != nil {
		t.Fatal(err)
	}

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(t.TempDir(), "kek.bin")
	if err := os.WriteFile(keyPath, key, 0o600); err != nil {
		t.Fatal(err)
	}
	provider, err := kek.NewLocalFiles(keyPath)
	if err != nil {
		t.Fatal(err)
	}

	h, err := api.Handler(st, api.Options{
		AdminToken: adminToken,
		OIDC:       verifier,
		Secrets:    secrets.New(st, provider),
		LeaseTTL:   2 * time.Second,
		LeasePoll:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, idp, st
}

func TestOIDCAdminRealm(t *testing.T) {
	srv, idp, st := newOIDCServer(t)

	if _, err := st.PutGrant(t.Context(), idp.Issuer(), store.GrantSubject, "u1", "admin", "test"); err != nil {
		t.Fatal(err)
	}
	valid := idp.Mint(t, oidctest.Claims{
		Subject: "u1", Email: "aaron@example.com", EmailVerified: true, Name: "Aaron",
	})

	// A granted OIDC token reaches the human realm at the grant's role.
	var me struct {
		Kind, Email, Role string
		Permissions       []string
	}
	if code := call(t, "GET", srv.URL+"/api/v1/me", valid, "", &me); code != 200 {
		t.Fatalf("me with OIDC token = %d", code)
	}
	if me.Kind != "user" || me.Email != "aaron@example.com" || me.Role != "admin" {
		t.Fatalf("me = %+v", me)
	}
	if len(me.Permissions) != len(perm.All) {
		t.Fatalf("admin permissions = %d, want all %d", len(me.Permissions), len(perm.All))
	}

	// Break-glass still works alongside.
	var me2 struct{ Kind string }
	if code := call(t, "GET", srv.URL+"/api/v1/me", adminToken, "", &me2); code != 200 || me2.Kind != "breakglass" {
		t.Fatalf("break-glass me = %d %+v", code, me2)
	}

	// Bad tokens are one opaque 401.
	for name, tok := range map[string]string{
		"expired": idp.Mint(t, oidctest.Claims{Subject: "u1", TTL: -time.Minute}),
		"foreign": idp.MintForeign(t, oidctest.Claims{Subject: "u1"}),
		"none":    "",
	} {
		if code := call(t, "GET", srv.URL+"/api/v1/me", tok, "", nil); code != 401 {
			t.Errorf("%s token: code = %d, want 401", name, code)
		}
	}
}

// TestUngrantedIdentityGetsNothing is the ADR-0054 regression test, and the
// one this whole change exists for: before it, ANY identity the IdP would
// verify was JIT-provisioned into the default account at the users.role column
// default of 'admin'.
//
// It asserts two things, and the second matters as much as the first: the
// request is refused, AND no user row is created. A valid-but-unauthorized
// token is exactly what an attacker with a tenant-wide IdP holds, so
// provisioning one would turn every probe into a database write.
func TestUngrantedIdentityGetsNothing(t *testing.T) {
	srv, idp, st := newOIDCServer(t)

	tok := idp.Mint(t, oidctest.Claims{
		Subject: "stranger", Email: "stranger@example.com", EmailVerified: true,
	})
	for _, route := range []string{"/api/v1/me", "/api/v1/flows", "/api/v1/secrets", "/api/v1/runners"} {
		if code := call(t, "GET", srv.URL+route, tok, "", nil); code != 401 {
			t.Errorf("ungranted identity GET %s = %d, want 401", route, code)
		}
	}
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/x", tok, `{"value":"v"}`, nil); code != 401 {
		t.Errorf("ungranted identity PUT secret = %d, want 401", code)
	}

	users, err := st.Users(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(users) != 0 {
		t.Fatalf("ungranted identity created %d user row(s): %+v — a refused login must leave no trace", len(users), users)
	}
}

// TestGrantPrecedence pins ADR-0054 §2: subject beats email beats group, and
// within the group kind the MOST PRIVILEGED role wins — adding a group must
// never take access away.
func TestGrantPrecedence(t *testing.T) {
	srv, idp, st := newOIDCServer(t)
	ctx := t.Context()

	// Group-only identity, in two groups mapping to different roles.
	if _, err := st.PutGrant(ctx, idp.Issuer(), store.GrantGroup, "readers", "viewer", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutGrant(ctx, idp.Issuer(), store.GrantGroup, "builders", "developer", "test"); err != nil {
		t.Fatal(err)
	}
	tok := idp.Mint(t, oidctest.Claims{
		Subject: "g1", Email: "g1@example.com", EmailVerified: true,
		Groups: []string{"readers", "builders"},
	})
	var me struct{ Role string }
	if code := call(t, "GET", srv.URL+"/api/v1/me", tok, "", &me); code != 200 {
		t.Fatalf("group-granted me = %d", code)
	}
	if me.Role != "developer" {
		t.Fatalf("overlapping group grants gave role %q, want developer (most privileged wins)", me.Role)
	}

	// An email grant outranks the groups.
	if _, err := st.PutGrant(ctx, idp.Issuer(), store.GrantEmail, "g1@example.com", "operator", "test"); err != nil {
		t.Fatal(err)
	}
	if code := call(t, "GET", srv.URL+"/api/v1/me", tok, "", &me); code != 200 || me.Role != "operator" {
		t.Fatalf("email grant gave %d %q, want 200 operator (email beats group)", code, me.Role)
	}

	// A subject grant outranks the email — even a LESS privileged one, because
	// a statement about this exact person is the most specific thing said.
	if _, err := st.PutGrant(ctx, idp.Issuer(), store.GrantSubject, "g1", "viewer", "test"); err != nil {
		t.Fatal(err)
	}
	if code := call(t, "GET", srv.URL+"/api/v1/me", tok, "", &me); code != 200 || me.Role != "viewer" {
		t.Fatalf("subject grant gave %d %q, want 200 viewer (subject beats email)", code, me.Role)
	}
}

// TestUnverifiedEmailMatchesNoGrant: an unverified email is a claim about an
// address, not an identity — several IdPs emit whatever the user typed, so
// matching one would let anyone claim a granted colleague's address.
func TestUnverifiedEmailMatchesNoGrant(t *testing.T) {
	srv, idp, st := newOIDCServer(t)

	if _, err := st.PutGrant(t.Context(), idp.Issuer(), store.GrantEmail, "aaron@example.com", "admin", "test"); err != nil {
		t.Fatal(err)
	}
	tok := idp.Mint(t, oidctest.Claims{
		Subject: "impostor", Email: "aaron@example.com", EmailVerified: false,
	})
	if code := call(t, "GET", srv.URL+"/api/v1/me", tok, "", nil); code != 401 {
		t.Fatalf("unverified email matched an email grant: code = %d, want 401", code)
	}
}

// TestPermissionsAreEnforcedPerRoute walks the roles against routes that must
// and must not be reachable. A permission system with only positive tests is
// one that has never been shown to DENY anything (ADR-0054 §Consequences).
func TestPermissionsAreEnforcedPerRoute(t *testing.T) {
	srv, idp, st := newOIDCServer(t)
	ctx := t.Context()

	token := func(role, sub string) string {
		t.Helper()
		if _, err := st.PutGrant(ctx, idp.Issuer(), store.GrantSubject, sub, role, "test"); err != nil {
			t.Fatal(err)
		}
		return idp.Mint(t, oidctest.Claims{Subject: sub, Email: sub + "@example.com", EmailVerified: true})
	}

	cases := []struct {
		role, method, path, body string
		want                     int
	}{
		// A viewer reads and writes nothing.
		{"viewer", "GET", "/api/v1/flows", "", 200},
		{"viewer", "PUT", "/api/v1/secrets/x", `{"value":"v"}`, 403},
		{"viewer", "POST", "/api/v1/runner-tokens", `{}`, 403},

		// A developer authors but cannot PROMOTE, and cannot write secrets.
		{"developer", "GET", "/api/v1/flows", "", 200},
		{"developer", "POST", "/api/v1/flows/nope/versions/1/publish", `{}`, 403},
		{"developer", "PUT", "/api/v1/secrets/x", `{"value":"v"}`, 403},
		{"developer", "POST", "/api/v1/runner-tokens", `{}`, 403},

		// An operator runs the fleet but does not author flows or hold keys.
		{"operator", "POST", "/api/v1/runner-tokens", `{}`, 201},
		{"operator", "GET", "/api/v1/audit", "", 200},
		{"operator", "PUT", "/api/v1/flows/x", `{}`, 403},
		{"operator", "POST", "/api/v1/keys/rotate", `{}`, 403},

		// Only admin administers users.
		{"publisher", "GET", "/api/v1/grants", "", 403},
		{"operator", "GET", "/api/v1/grants", "", 403},
		{"admin", "GET", "/api/v1/grants", "", 200},
	}
	for _, c := range cases {
		tok := token(c.role, c.role+"-sub")
		code := call(t, c.method, srv.URL+c.path, tok, c.body, nil)
		if code != c.want {
			t.Errorf("%s %s %s = %d, want %d", c.role, c.method, c.path, code, c.want)
		}
	}
}

func TestSecretEndpoints(t *testing.T) {
	srv, _, st := newOIDCServer(t)

	// Put + list (metadata only, never values).
	var put struct {
		Name    string
		Version int
	}
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/api_key", adminToken,
		`{"value":"super-secret-value"}`, &put); code != 201 || put.Version != 1 {
		t.Fatalf("put = %d %+v", code, put)
	}
	req, _ := call2t(t, "GET", srv.URL+"/api/v1/secrets", adminToken, "")
	if strings.Contains(req, "super-secret-value") {
		t.Fatal("secret list leaked a value")
	}
	if !strings.Contains(req, `"api_key"`) {
		t.Fatalf("secret list missing name: %s", req)
	}

	// Bad name rejected.
	if code := call(t, "PUT", srv.URL+"/api/v1/secrets/bad%20name", adminToken, `{"value":"v"}`, nil); code != 422 {
		t.Fatalf("bad name = %d, want 422", code)
	}

	// Deploy referencing a missing secret → 422 naming it.
	doc := `{"name":"f","source":{"connector":"gen","action":"gen"},
	  "sink":{"connector":"http","action":"post","config":{"token":{"$secret":"nope"}}}}`
	body, code := call2t(t, "PUT", srv.URL+"/api/v1/flows/f", adminToken, doc)
	if code != 422 || !strings.Contains(body, "nope") {
		t.Fatalf("deploy with missing ref = %d %s", code, body)
	}
	// Existing ref deploys fine. Publish and expose it too: a non-queue grant
	// now needs an execution intent, and the hub only authorizes one for a
	// published flow it currently hands to runners (ADR-0055 §3).
	doc = strings.ReplaceAll(doc, "nope", "api_key")
	deployPublishExpose(t, srv, "f", doc)

	// Runner resolve: needs runner realm; admin token gets 401.
	if code := call(t, "POST", srv.URL+"/api/v1/secrets/resolve", adminToken,
		`{"names":["api_key"]}`, nil); code != 401 {
		t.Fatalf("resolve with admin token = %d, want 401", code)
	}
	tok, _, err := st.CreateRegistrationToken(t.Context(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := st.RegisterRunner(t.Context(), tok, "r1")
	if err != nil {
		t.Fatal(err)
	}
	// Resolution needs a task grant (ADR-0055): flow "f" above references
	// api_key, which is what authorizes this runner to decrypt it.
	grant, gcode := directGrant(t, srv, secret, "f", nil, []string{"api_key"})
	if gcode != 201 {
		t.Fatalf("task-grant = %d", gcode)
	}
	var resolved struct{ Secrets map[string]string }
	if code := callGrant(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, grant,
		`{"names":["api_key"]}`, &resolved); code != 200 || resolved.Secrets["api_key"] != "super-secret-value" {
		t.Fatalf("resolve = %d %+v", code, resolved)
	}

	// A name the hub cannot serve → 404 with names only. Reached by deleting
	// the secret between grant and resolve, since a name no stored flow
	// references never gets a grant at all.
	second, gcode := directGrant(t, srv, secret, "f", nil, []string{"api_key"})
	if gcode != 201 {
		t.Fatalf("second task-grant = %d", gcode)
	}
	if code := call(t, "DELETE", srv.URL+"/api/v1/secrets/api_key", adminToken, "", nil); code != 204 {
		t.Fatalf("delete = %d", code)
	}
	body, code = callGrantRaw(t, "POST", srv.URL+"/api/v1/secrets/resolve", secret, second, `{"names":["api_key"]}`)
	if code != 404 || !strings.Contains(body, "api_key") || strings.Contains(body, "super-secret-value") {
		t.Fatalf("resolve missing = %d %s", code, body)
	}
}

// call2t issues a request and returns the raw body + status for
// content assertions (leak checks need the exact bytes).
func call2t(t *testing.T, method, url, token, body string) (string, int) {
	t.Helper()
	raw, _, code := call3t(t, method, url, token, body)
	return raw, code
}

// call3t is call2t plus the response headers, for the contracts that live
// outside the body — media-type parameters, pagination cursors.
func call3t(t *testing.T, method, url, token, body string) (string, http.Header, int) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, rd)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw), resp.Header, resp.StatusCode
}
