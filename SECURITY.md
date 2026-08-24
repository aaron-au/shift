# Security policy

## Supported versions

SHIFT has not cut a release yet. There are no tags, and `pkg/buildinfo.Version`
defaults to `dev` unless a build stamps it.

| Version | Supported |
|---|---|
| `main` | Yes. Fixes land here |
| Anything else | No |

Once releases exist, this table gets a supported window and this line goes
away. Until then, "upgrade" means "pull `main`".

## Reporting a vulnerability

**Please do not open a public issue for a security problem.**

Report it privately through GitHub's private vulnerability reporting:
[github.com/aaron-au/shift/security/advisories/new](https://github.com/aaron-au/shift/security/advisories/new).
That opens a draft advisory only the maintainer and you can see, and it keeps
the whole exchange in one place.

If private advisories are not enabled on the repository or you cannot reach
GitHub, email `security@REPLACE-ME.invalid`.

> **Placeholder.** The repository declares no security contact address, so the
> address above is deliberately non-routable. Replace it with a real mailbox
> before publishing this file anywhere a reporter will act on it, or delete the
> fallback and rely on GitHub advisories alone.

A useful report includes:

- what an attacker gets, stated as a capability rather than a CVE class
- the affected component (`hub`, `runner`, `gateway`, `sdk`, a connector, the
  engine) and the commit you tested
- reproduction steps, ideally a failing test or a flow document
- your configuration, specifically whether `SHIFT_REQUIRE_SIGNED`,
  `SHIFT_RUNNER_USERS` and `SHIFT_ALLOW_CODE_STEPS` were set

## What to expect

| Stage | Target |
|---|---|
| Acknowledgement | 3 working days |
| Initial assessment, with a severity and whether it is accepted | 10 working days |
| Fix or a documented mitigation for a confirmed high-severity issue | 30 days |
| Public advisory | After the fix lands, or 90 days from the report, whichever is first |

These are targets from a single maintainer, not a contractual SLA. If something
slips, you will be told rather than left waiting.

## Disclosure

Coordinated disclosure. Give the fix a chance to land before publishing. The
90-day mark is a ceiling rather than a negotiation: if a fix is not out by then,
the advisory is published anyway with whatever mitigation exists, because
silence past that point protects nobody but the maintainer.

Reporters are credited in the advisory unless they ask not to be. There is no
bug bounty.

## Already known

Several weaknesses are documented rather than hidden, and reporting them again
will not tell anyone anything new. The current list, with what is being done
about each, is in
[docs/security/threat-model.md](docs/security/threat-model.md). Section 4 is the
gap table. The largest entries are hub authorization
([ADR-0054](docs/adr/0054-hub-authorization.md)), runner secret scope
([ADR-0055](docs/adr/0055-task-scoped-secret-capability.md)), and the
flow-author-controlled `allow_local` switch.

The compose and Kubernetes bundles under `deploy/` ship hard-coded credentials
on purpose. They are labelled in-file, they are demos, and they are not a
finding.

## Scope

In scope: `engine/`, `sdk/`, `connectors/`, `runner/`, `hub/`, `gateway/`,
`pkg/`, and the deployment manifests under `deploy/` where a default would harm
someone who followed the documentation.

Out of scope: anything in `_archive/`, which is the retired 2025 prototype kept
for reference and never built or deployed.
