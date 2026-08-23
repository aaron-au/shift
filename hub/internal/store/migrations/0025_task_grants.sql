-- Task-scoped secret capabilities (ADR-0055).
--
-- ADR-0010 put secret resolution on the RUNNER on purpose: plaintext never
-- enters the queue, a task read, or a log. What it never settled is *which*
-- secrets a runner may pull. Until this table existed the answer was "every
-- secret in the tenant" — POST /api/v1/secrets/resolve took a caller-supplied
-- list of names bound to an account and to nothing else. One compromised
-- runner process, or one leaked runner credential, drained the account in a
-- handful of requests. Runners are the most exposed component in the topology
-- (they reach into customer networks and host third-party connector binaries)
-- and therefore the credential most likely to leak. The audit log recorded the
-- extraction; it did not bound it.
--
-- A grant is the bound. It is issued IN THE SAME TRANSACTION as the lease that
-- justifies it (store.Claim), so there is no reachable state in which a runner
-- holds a lease without a grant, or a grant without the lease it was issued
-- for. It names the exact secrets and connections reachable from that task's
-- document — including the secrets referenced INSIDE those connections, which
-- the document itself never mentions (ADR-0034) — and nothing else.
--
-- WHY A ROW RATHER THAN A SIGNED TOKEN (ADR-0055 §4). An HMAC or Ed25519
-- capability over the same claims needs no table and no read. It also cannot
-- be revoked, cannot be made single-use without a table anyway, and — the
-- property doing most of the work here — cannot check that the lease is STILL
-- live. A runner whose lease expired is already forbidden to report results
-- (ADR-0009 zombie-result rejection); it must be equally forbidden to decrypt,
-- or the two rules disagree about what an expired lease means. The hub is a
-- Postgres control plane already inside the claim transaction, so a row is the
-- cheaper honest answer.
CREATE TABLE task_grants (
    id         UUID  PRIMARY KEY,
    account_id UUID  NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,

    -- SHA-256 of a 256-bit random token, and only that. Same rule the runner's
    -- own registration secret follows (ADR-0009): a hub database that leaks
    -- must not hand the reader a working capability. The plaintext token is
    -- returned exactly once, on the lease response, and never again.
    token_hash BYTEA NOT NULL,

    -- The runner the grant was issued TO. A grant is not bearer-transferable:
    -- consumption re-checks this against the authenticated caller, so a token
    -- lifted off one runner is useless on another. CASCADE because deleting a
    -- runner IS revoking it (ADR-0044) — leaving its grants behind would leave
    -- live capabilities belonging to an identity the hub has just destroyed.
    runner_id  UUID  NOT NULL REFERENCES runners(id) ON DELETE CASCADE,

    -- NULL for the non-queue grant of ADR-0055 §3. Webhook, direct and
    -- synchronous executions never enter the queue (ADR-0016), so they have no
    -- lease to hang a grant on; they get one authorized against a flow
    -- document the hub already holds under that name instead. Nullable rather
    -- than a sentinel so the FK still means what it says for queued work.
    task_id    UUID  REFERENCES tasks(id) ON DELETE CASCADE,
    attempt    INT   NOT NULL DEFAULT 0,

    -- Recorded for the audit trail and for the non-queue check, which is a
    -- statement about a flow NAME rather than about a task.
    flow_name  TEXT  NOT NULL,

    -- The authorized set, as names. Never values — this table is control
    -- plane, and a grant that stored what it authorizes would be the very
    -- credential store it exists to protect. Empty arrays are legitimate: a
    -- flow that references nothing gets a grant that authorizes nothing, which
    -- is a stronger statement than no grant at all.
    secret_names     TEXT[] NOT NULL DEFAULT '{}',
    connection_names TEXT[] NOT NULL DEFAULT '{}',

    -- Equal to the lease expiry for a queued task. A capability that outlived
    -- the work it was issued for would be a standing key.
    expires_at TIMESTAMPTZ NOT NULL,

    -- Single use (ADR-0055 §2). The runner resolves exactly once per attempt —
    -- leaseloop calls bind.Apply once, before the pipeline is built — so a
    -- second consumption is a bug or a replay, and both should be loud. A
    -- re-dispatched attempt gets a fresh grant from its own claim.
    consumed_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The consume path looks a grant up by id and then verifies everything else in
-- Go (constant-time hash compare, account, runner, live lease, subset). The
-- primary key already serves that lookup; what it does not serve is the join
-- back to the task, which the live-lease check performs on every resolve.
CREATE INDEX task_grants_task ON task_grants (task_id) WHERE task_id IS NOT NULL;

-- Retention. Grants are short-lived by construction but high-volume — one per
-- lease — so the sweep needs an ordered path to the dead ones rather than a
-- sequential scan of the whole table every ten minutes. Consumed rows are
-- deleted on the same pass, so the predicate is deliberately only on
-- expires_at: a partial index excluding consumed rows would have to be
-- maintained on every consume for no gain.
CREATE INDEX task_grants_sweep ON task_grants (expires_at);
