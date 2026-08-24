-- Execution intents: a non-queue grant must name work the hub assigned
-- (ADR-0055 §3, revised after the 2026-08-23 adversarial review).
--
-- WHAT WENT WRONG. The first cut of the non-queue path let a runner POST a
-- flow NAME to /api/v1/task-grants and authorized it against the union of
-- every stored version of that flow. That proved one thing — "some document
-- under this name mentions this reference" — and was read as if it proved
-- another: "this runner is executing that document now". It is not the same
-- statement, and the gap between them was the whole vulnerability:
--
--   * A runner could name ANY flow in its tenant, including flows it has never
--     been given and will never run. One compromised runner credential minted
--     short-lived capabilities for those flows' secrets at will, repeatedly,
--     with no execution attached to any of them.
--   * The union ran over DRAFT versions too. A developer holds flows:write,
--     which is enough to write a connection and to deploy a draft. Adding a
--     {"$secret":"payroll"} reference to an unpublished draft therefore handed
--     every runner in the tenant authority over that secret — an escalation
--     from "can edit flows" to "can have any runner read any secret", with the
--     ADR-0054 publish separation doing nothing to stop it.
--
-- The queue path never had this problem, because a lease IS an assignment: the
-- hub picked the task, the version and the runner, in one transaction, and the
-- grant hangs off that. The non-queue paths — webhook, gateway ingress, direct
-- POST, synchronous run (ADR-0016) — have no lease, so they had nothing to
-- hang a grant on and the old design substituted the runner's own word.
--
-- WHAT AN INTENT IS. The missing assignment, made explicit and durable. Before
-- a non-queue execution may obtain a grant, the runner declares the execution
-- and the hub decides whether to authorize it, from facts the hub owns:
--
--   * the flow has a PUBLISHED version (drafts are unreachable from here — a
--     draft is not deployed work, and ADR-0054 says publishing is the
--     privileged act);
--   * the hub currently exposes that flow to runners, either as an enabled
--     webhook or as a gateway route whose label selector this runner's
--     hub-asserted labels satisfy (ADR-0038 §5, ADR-0041 §3 — labels live on
--     the runners row precisely because a runner that could state what it IS
--     could place itself);
--   * the caller is the runner the intent is issued to, and no other.
--
-- The intent pins the flow VERSION at that moment, and the grant's authorized
-- set is computed from that one version's document — never a union. A
-- reference that exists only in a draft is therefore unreachable by any
-- runner, which is the escalation above, closed.
--
-- WHY A SEPARATE TABLE rather than columns on execution_status. They look
-- alike: both are one non-queue execution, keyed by an id the runner minted.
-- They are not alike in lifetime or in audience. An execution_status row is
-- CALLER-facing, lives up to seven days, and is read over the internet through
-- the gateway (ADR-0042 §3); an intent is a two-minute authorization artefact
-- that no caller may ever see. More decisively, execution_status rows do not
-- exist on most non-queue paths: fire-and-forget deliberately writes none
-- (§3d), and neither the synchronous @response path nor a plain POST /hooks/…
-- writes one. Bolting authorization onto a row that is absent exactly where
-- the authorization is needed would have made the check optional in practice,
-- and an optional check is not one.
CREATE TABLE execution_intents (
    -- The INVOCATION id, minted by the runner. Primary key, so declaring the
    -- same invocation twice is a conflict rather than a second authorization:
    -- replaying a captured intent-open cannot manufacture a fresh capability.
    id         UUID PRIMARY KEY,

    account_id UUID NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,

    -- The runner this intent belongs to, and the only one that may spend it.
    -- CASCADE because deleting a runner IS revoking it (ADR-0044); an intent
    -- outliving its runner would be an assignment to nobody.
    runner_id  UUID NOT NULL REFERENCES runners(id) ON DELETE CASCADE,

    -- The exact flow AND version the grant will be computed from. Both, not
    -- one: flow_id survives a rename and is what the join uses, flow_name is
    -- what the audit row and the refusal message have to say out loud.
    flow_id      UUID NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
    flow_name    TEXT NOT NULL,
    flow_version INT  NOT NULL,

    -- How the hub justified it: 'webhook' or 'gateway'. Recorded because an
    -- operator reading the audit trail after a leak needs to know which
    -- exposure made a flow reachable, and because removing that exposure is
    -- the remediation.
    assignment TEXT NOT NULL,

    -- Short by construction. An intent covers the gap between "I am about to
    -- run this" and "I have my grant", which is one round trip; anything
    -- longer is a standing authorization, which is what this replaces.
    expires_at TIMESTAMPTZ NOT NULL,

    -- Single use. The grant issue stamps this in the same transaction that
    -- writes the grant row, so an intent can fund exactly one capability.
    consumed_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Retention, swept on the same pass as execution_status and task_grants.
-- Intents are as high-volume as non-queue executions are, and a table of dead
-- authorizations that only grows is a table nobody prunes.
CREATE INDEX execution_intents_sweep ON execution_intents (expires_at);

-- The grant issue looks an intent up by id and verifies the rest in Go; the
-- primary key serves that. This one serves the operator question instead —
-- "what did runner R claim to be executing" — which is the first thing asked
-- after a runner is suspected, and a sequential scan is a poor answer to it.
CREATE INDEX execution_intents_runner ON execution_intents (runner_id, created_at DESC);

-- The grant a non-queue execution receives is now traceable to the intent that
-- funded it. Without this the audit trail stops at "a grant existed"; with it,
-- "which execution, of which version, on which runner" is one join away.
ALTER TABLE task_grants ADD COLUMN intent_id UUID REFERENCES execution_intents(id) ON DELETE SET NULL;

-- The flow VERSION the grant's authorized set was computed from. 0 for a
-- queued grant, whose task row already records its own version. Recorded here
-- because "which version did this capability come from" must be answerable
-- from the capability, not reconstructed from whatever is published today.
ALTER TABLE task_grants ADD COLUMN flow_version INT NOT NULL DEFAULT 0;
