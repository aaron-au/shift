# Sprint index, 2026-08-23 to ~2026-09-04

Five documents in this folder. This one is the map. An agent executing a stream needs only its own document plus CLAUDE.md.

| Doc | What | Branch |
|---|---|---|
| `01-phase0-land.md` | Land the unpushed security stack. Sequential, blocks everything. | existing branches |
| `02-stream-a-performance.md` | Engine performance (issues #1, #3, concat, starlark ceiling) | `perf/ndjson-and-aggregate` |
| `03-stream-b-connection-security.md` | Gateway hardening, install material, supply chain | `feat/gateway-and-supply-chain` |
| `04-stream-c-assurance-placement.md` | Register debt, e2e stability, ADR-0030 lease half | `test/register-debt-and-placement` |

## Dependency graph

```
Phase 0 (days 1-2, one agent or the human)
   |
   +-- Stream A (engine only)
   +-- Stream B (gateway, hub api, CI)
   +-- Stream C (store, e2e, docs)

Cross-stream edges:
  A2 before C5          A2 owns engine/format/ndjson this sprint; C5's ndjson cases wait
  C2 before C4          immutability check must exist before migration 0027 lands
  A4 blocks C7 picks    C7 must not pick the spill/governor sweep items while A4 is open
```

Every stream branches off main after Phase 0 lands. No stream-to-stream merges. Each stream PRs into main independently, small PRs preferred over one stream-sized PR.

## Conflict hotspots

Check this table before touching a file another stream owns.

| Path | Owner | Rule |
|---|---|---|
| `engine/format/ndjson/*` | Stream A | C5 and C6 exclude ndjson entirely |
| `engine/spill/`, `engine/mem/` | Stream A (A4) | C7 avoids the spill-exhaustion and governor-drift picks |
| `hub/internal/store/migrations/` | Stream C (owns 0027) | 0026 was already taken by `0026_execution_intents.sql` in Phase 0; C4's group migration is **0027**. If B needs a migration it renumbers behind C's at rebase |
| `hub/internal/api/routesweep_test.go` | Stream B (B1) | C never touches it |
| `docs/assurance/test-conformance.md` | all streams append | append-only; merge conflicts resolved by union, never by dropping a row |

## Agent assignment

Three agents, one per stream, started after Phase 0 merges. A fourth agent, if available, takes A5/A6 or B6 (independent stretch items).

## Merge order

Phase 0 first. Then C1 (docs sweep, trivial) and B5 (deletions) early because they conflict least when fresh. After that, as-ready, respecting: A2 before C5, C2 before C4, B2 before B3.

## Gates, verbatim, on every PR

- `golangci-lint cache clean && make check` locally before push. The cache clean matters, stale caches both hide and fabricate findings.
- Coverage floors never go down. Raise them with `make cover-bump` when a package's coverage rises.
- Every new invariant gets a register row in `docs/assurance/test-conformance.md` with a test that would fail if the invariant broke.
- Resolving an ADR's open question means annotating that ADR, not a new ADR. Deviating from a locked decision needs a superseding ADR.
- No payload, secret, or token in any error string or log line. `engine/payloadtest` gates the engine side; the same rule applies by hand elsewhere.

## Sizing

Core, fits the sprint with three agents: Phase 0; A1, A2, A4; B5, B1, B2; C1, C2, C3, C4.

Stretch, start only when the stream's core items are merged: A3 (SWAR, sprint-sized by itself), A5, A6; B3, B4 (one connector only), B6, B7; C5, C6, C7 (two picks).

Excluded this sprint by decision: ADR-0033 core-budget licensing.
