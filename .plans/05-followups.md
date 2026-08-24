# Follow-ups found during the sprint

Things discovered while executing the plan that have no home in it. Recorded here so they are not lost twice.

## Found by C1, 2026-08-24

### A hole in the queue path that ADR-0055 closed on the direct path

`Store.Enqueue` accepts an explicit draft version. Its own doc comment says this is for smoke-testing. `documentGrantScope` then derives the lease grant from whatever document sits on the task row.

A `developer` holds `flows:write` and `exec:run`. That is enough to deploy a draft naming any secret in the account, enqueue it, and route the value out.

ADR-0055 §3 closed exactly this shape on the non-queue path. The queue path predates the question. This is an ADR, not a docs fix, and not a sprint item. It wants an issue.

### Three roadmap items whose only written home was HANDOVER.md

C1 deleted HANDOVER.md as instructed. Nothing else in the repo records these:

1. **Path expressiveness.** Predicates, wildcards and recursive descent in `engine/record/path.go`. Note from the original: `GetAll` should sit beside `Get` rather than change it.
2. **A mapper expression layer.** Explode and group matter most here, because the EDI reader emits one record per segment.
3. **Profiles, derived and never maintained.** Fixed-width layouts first. References issue #100.

HANDOVER's other items already have homes: A2, A6, Stream B, the register, ADR-0050.

Also gone with HANDOFF.md: a manual recipe for a throwaway `hubd` plus seed plus runner, with no compose and no TLS. `docs/dev/06-hub.md` and `deploy/README.md` cover the automated path. The manual one is preserved in the appendix below rather than promoted into `deploy/README.md`, because it predates ADR-0054 and nobody has run it since. Verify it, then give it a real home.

## Appendix: the manual dev stack, unverified

Copied out of HANDOFF.md before it was deleted. Written 2026-07-20, which is before ADR-0054 changed how an identity is admitted, so the break-glass parts are the parts most likely to be wrong now. Do not paste this into a doc until someone has run it end to end.

The `make up` bundle is heavy, TLS plus Dex. For eyeballing, this ran hubd over plain HTTP against the dev Postgres. Port 8400 may be a running compose bundle, hence 8410.

```
# pick any dev break-glass token (>=16 chars); keep it out of git
export ADMIN=$(openssl rand -hex 16)
# dev Postgres (compose.dev.yml) — container shift-postgres on :5432
export SHIFT_TEST_PG="postgres://shift:$PGPASS@127.0.0.1:5432/shift?sslmode=disable"  # PGPASS = compose.dev.yml POSTGRES_PASSWORD

# hubd on :8410, break-glass token, KEK for secrets, rate limits off
cd hub && go build -o /tmp/hubd ./cmd/hubd
SHIFT_HUB_DB="$SHIFT_TEST_PG" SHIFT_HUB_ADMIN_TOKEN="$ADMIN" \
  SHIFT_HUB_LISTEN="127.0.0.1:8410" SHIFT_HUB_KEK_FILE="/tmp/bootstrap/kek.bin" \
  /tmp/hubd
# dashboard: http://127.0.0.1:8410  (login: paste $ADMIN)
# metrics:   curl http://127.0.0.1:8410/metrics
```

To get connectors with v2 descriptors into that hub, so the builder's config forms and connector list populate, seed with shift-bootstrap over HTTP:

```
mkdir -p /tmp/shiftconns /tmp/bootstrap
(cd connectors && go build -o /tmp/shiftconns/shift-connector-gen ./cmd/shift-connector-gen \
  && go build -o /tmp/shiftconns/shift-connector-http ./cmd/shift-connector-http)
(cd hub && go build -o /tmp/shift-bootstrap ./cmd/shift-bootstrap)
/tmp/shift-bootstrap certs -dir /tmp/bootstrap
SHIFT_HUB_ADMIN_TOKEN="$ADMIN" /tmp/shift-bootstrap seed \
  -dir /tmp/bootstrap -hub http://127.0.0.1:8410 -connectors /tmp/shiftconns
# (creates the KEK file above, publisher key, uploads gen+http v2-signed, mints a runner token)

# a runner (fresh single-use token each start):
cd runner && go build -o /tmp/runnerd ./cmd/runnerd
TOK=$(curl -s -XPOST http://127.0.0.1:8410/api/v1/runner-tokens -H "Authorization: Bearer $ADMIN" -d '{}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')
SHIFT_HUB_REG_TOKEN="$TOK" /tmp/runnerd -hub http://127.0.0.1:8410 -listen 127.0.0.1:8341 \
  -connector-dir /tmp/shiftconns -connector-cache /tmp/conncache -name dev
```

Rate limits are flags, `-rl-admin-rps`, `-rl-runner-rps` and `-rl-public-rps` on hubd, `-rl-webhook-rps` on runnerd. Zero turns one off.

### An unverifiable claim left in place

`docs/dev/10-testing.md` opens with "three review sweeps that found 19 real bugs". The register's sweep log lists two sweeps. HANDOVER.md claimed 27 bugs as of 2026-08-11. C1 could not derive a defensible number cheaply and left the sentence alone. Somebody who was there should correct it.

### Corrected against code, worth knowing

- An identity with no grant gets 401 on the API and 403 on the browser callback, not 403 everywhere (`hub/internal/api/auth.go:199,379`). The API answer is opaque on purpose, so it is not an oracle for which subjects exist.
- `SHIFT_HUB_BOOTSTRAP_ADMIN` goes inert once any grant exists. `SHIFT_HUB_ADMIN_TOKEN` does not. It is admin for as long as it is set.
- The ADR-0055 register family runs TC-050 to TC-063, not TC-057 as `04-stream-c-assurance-placement.md` says. Thirteen closed rows plus TC-056, retracted the day it was written.
