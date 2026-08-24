-- Authorization: permissions, membership, and the end of JIT admin (ADR-0054).
--
-- What this replaces: users.role defaulted to 'admin' and UpsertUserByOIDC
-- provisioned any identity the IdP would verify. An organization-wide Entra
-- tenant, or a Google login with no hosted-domain restriction, was therefore a
-- public administrator signup form for the whole control plane — secrets,
-- publisher keys, connector artifacts, runners, gateways, routes, schedules.
--
-- Two changes, and they are separable on purpose. This file does membership:
-- an identity gets access only if a GRANT says so. The permission split (what
-- a role may then do) lives entirely in Go, in hub/internal/perm, because a
-- permission set is read far more often than it is migrated.

-- identity_grants is the membership list. It answers one question — "may this
-- verified identity in, and as what?" — before any user row is written.
--
-- match_kind is the identity FACET the grant matches on, and the three are not
-- interchangeable:
--   subject  (issuer, sub) — the stable identity. Survives an email change,
--            which is exactly why an IdP emits it.
--   email    matched ONLY against a verified email. An unverified email is a
--            claim about an address, not an identity, and several IdPs will
--            emit whatever the user typed.
--   group    matched against any entry of the groups claim. This is how a
--            deployment delegates membership to the IdP where it belongs.
--
-- No UNIQUE across (account_id, issuer, match_kind, match_value) would let the
-- same mapping exist twice with different roles, so there is one, and an
-- update rewrites the role in place.
CREATE TABLE identity_grants (
    id          UUID PRIMARY KEY,
    account_id  UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
    issuer      TEXT NOT NULL,
    match_kind  TEXT NOT NULL CHECK (match_kind IN ('subject', 'email', 'group')),
    match_value TEXT NOT NULL,
    role        TEXT NOT NULL CHECK (role IN ('admin', 'publisher', 'developer', 'operator', 'viewer')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by  TEXT NOT NULL DEFAULT '',
    UNIQUE (account_id, issuer, match_kind, match_value)
);

-- The login lookup is (issuer, match_kind, match_value) across every account:
-- a login does not know its account until a grant names one.
CREATE INDEX identity_grants_lookup ON identity_grants (issuer, match_kind, match_value);

-- The role vocabulary grows from two to five (ADR-0054 §1). The old CHECK
-- allowed only ('admin','viewer'), so it has to be replaced rather than
-- widened in place.
ALTER TABLE users DROP CONSTRAINT users_role_check;
ALTER TABLE users ADD CONSTRAINT users_role_check
    CHECK (role IN ('admin', 'publisher', 'developer', 'operator', 'viewer'));

-- The column default becomes the LEAST privilege. After this migration every
-- insert names a role taken from the matching grant, so the default should be
-- unreachable — and a default that is only reachable by accident is precisely
-- the one that must be harmless. It was 'admin'.
ALTER TABLE users ALTER COLUMN role SET DEFAULT 'viewer';

-- Backfill: every user that already exists keeps working, at the role they
-- already hold. An upgrade must not lock out the people running the platform;
-- the change is that no NEW stranger joins them.
INSERT INTO identity_grants (id, account_id, issuer, match_kind, match_value, role, created_by)
SELECT gen_random_uuid(), u.account_id, u.issuer, 'subject', u.subject, u.role, 'migration:0024'
FROM users u
ON CONFLICT (account_id, issuer, match_kind, match_value) DO NOTHING;
