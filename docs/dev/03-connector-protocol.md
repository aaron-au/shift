# 03 — The Connector Protocol (`sdk/`, `proto/`, `connectors/`)

Connectors are standalone binaries, never compiled into the runner
(ADR-0001; v0's Go-plugin `.so` approach is the cautionary tale). The
protocol is deliberately small — read `proto/connector/v1/connector.proto`
alongside this doc; ADR-0007 records the reasoning.

## The spawn contract

The host (runner) does, in order:

1. Creates a fresh **0700** temp dir; picks `connector.sock` inside it.
2. Generates a 32-byte random hex **token**.
3. Spawns the binary with env vars `SHIFT_CONNECTOR_SOCKET` and
   `SHIFT_CONNECTOR_TOKEN` — and an **allowlisted** environment, not the
   runner's (see below). Stderr passes through for connector logs.
4. **Waits for the socket file to appear** (`waitForSocket`, polling every
   200 µs), then dials and retries `Handshake` every 50 ms until it answers
   (handshake **is** the readiness probe), the child exits (fail fast — a
   waiter goroutine watches `cmd.Wait`), or the timeout (10 s default)
   passes. The order matters and is the whole of "Cold start: ~6 ms" below:
   the 200 µs poll is what stops the first RPC racing the child's bind, and
   the 50 ms retry is the fallback for when it does anyway.

The connector side is all inside `sdk.Serve(connector)`: bind the socket,
serve gRPC, honor SIGTERM/SIGINT and the `Shutdown` RPC via
`GracefulStop` (in-flight streams drain).

`Serve` also starts an **orphan watch**: every 2 s it checks `os.Getppid()`
and exits 0 if the answer is 1. Runners are disposable at any moment
(ADR-0002), so a `kill -9` on the runner would otherwise leave a connector
re-parented to init, serving a socket nobody owns. This is the answer to "my
connector exited on its own". It is on the subprocess path only — `ServeOn`,
which `sdktest` uses to run a connector in-process, skips it.

**The child's environment is an allowlist** (`sdk/host/env.go`). A connector
used to inherit `os.Environ()`, which handed every connector — including a
third-party one installed this morning — `SHIFT_HUB_CRED_FILE`,
`SHIFT_HUB_KEK_FILE`, `SHIFT_HUB_ADMIN_TOKEN`, the OIDC client secret and, on
a single-box deployment, the database DSN. Signing establishes *who published*
a connector, not what it may read. Three tiers cross, nothing else does:

| Tier | Contents | Changed by |
|---|---|---|
| Hygiene | `PATH` `HOME` `TMPDIR` `TZ` `LANG` `LC_ALL` `SSL_CERT_*` `*_PROXY` | code |
| Connector-owned `SHIFT_` | `SHIFT_FS_ROOTS` (fsconn's deployment jail), `SHIFT_ALLOW_LOCAL_EGRESS` (the internal-network capability, below) | code review |
| Deployment | names listed in `SHIFT_CONNECTOR_ENV_ALLOW`, for ambient cloud identity (`AWS_ROLE_ARN`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AZURE_CLIENT_ID`…) | operator |

A name in the third tier **may not start with `SHIFT_`** — otherwise the hole
that exists for IRSA would be one typo away from handing back the runner's hub
credential. To give a connector a value deliberately, use
`host.LaunchOptions.Env`; setting a variable on the runner and hoping it
arrives no longer works, and that is the point.

**Reaching the internal network is a deployment capability, not a config field**
(`SHIFT_ALLOW_LOCAL_EGRESS`, `sdk.RequireLocalEgress`). Every network connector
carries a post-DNS guard that refuses loopback, link-local (including
`169.254.169.254`), RFC1918/ULA and CGNAT, with an `allow_local` escape hatch for
the deployment that legitimately targets an internal system. That hatch used to
be ordinary flow configuration, so anyone who could author a flow could switch
the guard off for their own step and reach the runner's loopback services, the
pod network, the Kubernetes API or the cloud metadata endpoint. Bounding *who*
may author a flow does not fix it: authoring is a design-time permission and must
not silently carry the authority to open the runner's internal network.
ADR-0015's connector allow/deny policy cannot answer it either — that is
name-based and hub-wide, and a deployment needing the http connector at all has
to permit it.

So the document still *says* `allow_local` — the author declaring this step
targets something internal — but saying it is a **request**, not a grant. The
grant is `SHIFT_ALLOW_LOCAL_EGRESS=1` (or `true`, case-insensitive; anything
else, including unset, is a refusal) in the **runner's** environment, which only
an operator can set and which reaches a connector solely through the second tier
above. A connector refuses the document at **config-validation time** with an
error naming the variable — not in a dialer, where an author would learn only
that a connection failed.

Three connectors overload `allow_local` with a second, larger privilege, and
each is gated on the same capability *at its point of use* as well as in
validation: `sftp` (an unverified SSH host key), `ftp` (credentials over a
plaintext control connection) and `smtp` (sending to a server that never offers
STARTTLS). `ftp`'s `insecure_tls` is deliberately **not** covered — reachability
is an operator's decision about the network, while trusting an unverifiable
certificate is a per-target decision that belongs on the node where a reviewer
sees it.

Where it is set: `deploy/compose.yml` sets it (a single-box self-hosted bundle is
the legitimate case); `deploy/k8s/30-runner.yaml` deliberately does not.

**Auth:** every RPC — including Handshake — must carry the token in
metadata key `shift-token`; the server compares constant-time and returns
`Unauthenticated` otherwise. This is same-host hijack protection; binary
*authenticity* (signing) is the M4 registry's job.

**Version negotiation:** the host offers its protocol versions ascending;
the connector picks or rejects with `FailedPrecondition`. Bump
`sdk.ProtocolVersion` only with an ADR.

Current version: **2** (ADR-0051 added the exact decimal and temporal kinds to
the frame codec). Hosts offer `sdk.SupportedProtocolVersions()` = `{1, 2}`, so a
connector artifact built against an older SDK still attaches and reports 1 —
version 1 stays offered because a signed connector version stays runnable for as
long as a flow pins it (ADR-0047), and dropping it would retire every older
build at once. A sink whose connector negotiated 1 encodes with
`spill.NewEncoderProtocol1`, which refuses a decimal or timestamp with a message
naming the rebuild, rather than letting the connector's decoder fail on an
unknown tag. **A connector that handles the new kinds must therefore be rebuilt
against the current SDK** — negotiating 1 is not a soft degradation, it is a
refusal for those fields.

## How data crosses: frames

Batches are encoded with the engine binary codec (`engine/spill`) into one
`Frame{payload bytes, records int64}` per batch — protobuf never sees
individual records, so there is no per-record marshal tax and no forced
schema. Frame size therefore tracks batch size (~1 MiB target); gRPC
message limits are set to 64 MiB as a runaway guard. Measured cost of the
whole transport: **1.32×** in-process wall time with subprocess source and
sink (`docs/bench-M2.md`).

- **Source** (`Pull`): server-streaming. Request carries `action` +
  `config` (opaque JSON). Stream ends cleanly at EOF; action errors arrive
  as gRPC status errors (`InvalidArgument` for bad config, `Internal` for
  runtime failures).
- **Sink** (`Push`): client-streaming. First message is `PushOpen{action,
  config}`, then frames; the summary confirms total records. Note the gRPC
  quirk handled in `host.SinkStream.sendErr`: a failed `Send` reports
  `io.EOF` and the real error is parked on `CloseAndRecv`.

- **Describe** (`Describe`): unary. Returns the connector's identity plus,
  per action, its `direction` (`source`/`sink`) and an optional
  `config_schema` (JSON Schema, draft-07 subset). It is **not on the
  execution path** — the runner never calls it; publisher tooling does, to
  extract the signed *descriptor* (see below). Config stays opaque `bytes`
  on `Pull`/`Push`; `Describe` only publishes its *shape*. The response
  carries no `connection_schema` field, which is why `<binary> describe` and
  not this RPC is authoritative for signing (see "Config schemas & the
  descriptor").

## Resumable sources (ADR-0037)

A source may optionally support restarting from a position it previously
emitted. Two additive proto fields carry it, both absent by default, so every
existing connector is unaffected:

- `PullRequest.resume_from` — the opaque position to restart at. Empty means
  "from the beginning".
- `Frame.checkpoint` — an opaque position the connector asserts is safe to
  resume from *once every record up to that frame has been processed
  downstream*. Optional; nil means "no safe position yet" (mid-page,
  mid-transaction).

On the author side it is an optional interface, not a change to
`SourceAction`:

```go
type ResumableSource interface {
    SourceAction
    Resume(ctx context.Context, cur []byte) error
    Checkpoint() []byte
}
```

Three rules that are easy to get wrong:

- **A cursor is opaque to everyone but its producer.** The runner and the hub
  move these bytes around and store them as control metadata; neither parses
  them. That opacity is what keeps resumption on the control plane — a page
  token, a byte offset, a CDC LSN and a keyset high-water mark are all a few
  bytes, and none of them is payload.
- **An empty cursor must behave exactly like no cursor**, so the runner can
  forward whatever the hub returned without testing it first.
- **A cursor sent to a source that cannot honour it fails the stream**
  (`InvalidArgument`), and a `Resume` that cannot honour its cursor should
  return an error (`FailedPrecondition`). Neither may quietly start from the
  beginning: the runner asked to continue from a position, and a silent full
  replay lets it record progress that never happened — so the *next* resume
  skips that range for real. Failing is slower and correct; the runner falls
  back to a full replay.

Safety does not rest on the connector. The runner persists a checkpoint only
once the terminal sink has **confirmed** the records it covers, so an
implementation may report progress on every batch. A cursor recorded on source
progress alone would, on resume, skip records that were read but never
written.

The reference implementation is `fs`'s `get` source
(`connectors/internal/fsconn/resume.go`). It uses a **record ordinal** rather
than a byte offset, because the format readers buffer — the file position after
a batch is wherever the scanner filled to, not the logical end of the last
record. Skipping N records re-parses the prefix, which costs read bandwidth but
never mis-positions, and re-reading is far cheaper than re-writing to the sink.
The cursor also fingerprints the file (size + mtime) and pins the path, and
refuses to resume if either changed: an ordinal against a mutated file resumes
at the wrong place silently, which is worse than replaying.

## Config schemas & the descriptor (ADR-0018)

So the studio builder can render a typed config form per action, a
connector optionally declares a JSON Schema per action and the shape is
carried, **signed**, to the hub:

1. **Author** sets `Connector.Schemas[action] = []byte(jsonSchema)`.
   Secret-typed string fields carry `"x-shift-secret": true` so the builder
   offers a secret picker (`{"$secret":"name"}`). Optional — an action with
   no schema falls back to a raw-JSON editor.

   Optionally the author also sets `Connector.ConnectionSchema` (ADR-0034):
   one schema per connector, describing the settings that identify the
   **system** being talked to (host, port, credentials, TLS) rather than the
   verb. One per connector and not per action, because a host is a host whether
   you are reading or deleting. Those fields are authored once as a named
   Connection, referenced by many nodes, and **rejected on the node itself**,
   so an author cannot silently point one node at a different system than its
   siblings. A connector that declares none keeps every field on the node and
   its descriptor stays byte-identical to before the field existed.
2. **Descriptor.** `sdk.BuildDescriptor` + `sdk.CanonicalDescriptor` render
   a deterministic JSON blob (actions sorted by `direction,action`) — the
   *descriptor*. Two ways to extract it: `<binary> describe` (a non-serving CLI
   mode of `sdk.Serve`, no gRPC), or `host.ExtractDescriptor` (spawns + calls
   the `Describe` RPC).

   **They are not equivalent, and `<binary> describe` is the authoritative one
   for signing.** `describe` writes `CanonicalDescriptor(BuildDescriptor(c))`
   straight to stdout, so it carries everything the descriptor type holds. The
   RPC path is limited by the proto: `DescribeResponse` has fields for the
   identity, the per-action `config_schema` and `ConnectorMeta`, but **no
   `connection_schema` field at all**, so `sdk/server.go` cannot send one and
   `host.Describe` cannot read one. A connector that declares a
   `ConnectionSchema` therefore produces two different descriptors depending on
   which path extracted it, and only one of them is what the publisher signed.
   Today no shipped connector sets a connection schema, so the divergence is
   latent rather than live. Use `-describe` (or `-descriptor` from a
   `<binary> describe` capture) when signing until the proto field exists.
3. **Signing.** The publisher hashes the descriptor and folds the digest
   into `consign.Manifest.DescriptorDigest`; `Message()` then renders the
   **v2** signed form (`shift-connector-artifact-v2` + `descriptor-sha256`
   line). A manifest with no descriptor renders the byte-identical **v1**
   form, so pre-descriptor artifacts and signatures stay valid.
4. **Hub.** Upload carries the descriptor as base64 `X-Shift-Descriptor`;
   the hub re-hashes it, verifies the v2 signature fail-closed, and stores
   it verbatim (`connector_versions.descriptor`). `resolve`/`list` serve it
   back as base64 (byte-exact) so the runner re-verifies v2 and the builder
   renders forms **with no runner online**. The hub never parses it.

The descriptor is opaque signed bytes end to end — treated exactly like the
artifact digest, never re-marshaled (re-marshaling would change the bytes
and break the digest).

**Discovery metadata (M6e).** A connector may set `Meta *sdk.ConnectorMeta`
(description, category, icon, tags) — optional marketplace metadata that rides
*in* the descriptor, so it is signed and tamper-evident, and the hub still
never parses it (the studio decodes it client-side for the Marketplace browse
cards). `CanonicalDescriptor` sorts tags so re-hash is independent of declared
order; an absent `Meta` (nil) keeps the descriptor byte-identical to a
metadata-free one (v1/parity preserved).

**Publishing.** `shift-consign publish -key … -name … -version … -hub … \
-publisher-key … [-describe | -descriptor <file>] <artifact>` signs (v2 when a
descriptor is bound) and uploads in one step (`-describe` runs `<artifact>
describe` to extract the descriptor; the host must match the artifact's
os/arch).

`shift-consign sign` takes the same `-describe` / `-descriptor` pair and does
not upload. With neither it prints the digest and the v1 signature, as before.
With either, it binds the descriptor's SHA-256 into the manifest, signs the
**v2** message, and prints a third line — `descriptor: sha256:… (N bytes)` —
so a publisher signing out of band can check the hub stored the same blob.

## Writing a connector

Implement one or both interfaces (they mirror the engine's stream
contract, including the batch-lifetime rule):

```go
type SourceAction interface {
    Open(ctx context.Context, config []byte) error
    Next(ctx context.Context) (*record.Batch, error) // io.EOF when done
    Close() error
}
type SinkAction interface {
    Open(ctx context.Context, config []byte) error
    Write(ctx context.Context, b *record.Batch) error // must not retain b
    Close() error
}
```

Register factories (one fresh instance per stream) and serve:

```go
func main() {
    err := sdk.Serve(sdk.Connector{
        Name: "myconn", Version: "0.1.0",
        Sources: map[string]func() sdk.SourceAction{"read": newRead},
        Sinks:   map[string]func() sdk.SinkAction{"write": newWrite},
        Schemas: map[string][]byte{"read": []byte(readSchema)}, // optional (ADR-0018)
        ConnectionSchema: []byte(connSchema),                   // optional (ADR-0034)
        Compat:  "compatible",                                  // set at release
    })
    ...
}
```

`Compat` is this version's compatibility class relative to the one before it:
`"compatible"`, `"behaviour-change"` or `"breaking"` (ADR-0047 §6). Set it when
you release — the gate below checks it against the diff it claims to describe.

Guidelines (enforced by review, informed by the existing connectors):
- **Stream, never buffer bodies.** The http connector parses response
  bodies incrementally by wrapping them in the engine's ndjson reader;
  its sink POSTs per batch (memory bounded by batch size).
- Build records with a reused `record.Batch` + builder; reuse scratch
  buffers (`fmt.Appendf` into a slice, not `Sprintf`).
- Config is a JSON document; validate in `Open` and fail there
  (surfaces as `InvalidArgument`).
- Network-facing connectors need SSRF posture: the http connector refuses
  loopback/link-local **post-DNS-resolution** unless `allow_local` is set —
  and `allow_local` is only honoured when the deployment granted
  `SHIFT_ALLOW_LOCAL_EGRESS` (call `sdk.RequireLocalEgress` from your config
  validation; see the environment section above).
- **Secrets reach you as ordinary config values, already resolved.** An author
  writes `{"$secret":"name"}` in the flow document (`pkg/flowdoc/secretref.go`);
  the runner collects those refs, pulls the plaintexts from the hub per task
  (`hubclient.ResolveSecrets`, ADR-0010) and substitutes them before your
  `Open` sees the config, so a connector never learns a secret's name and the
  plaintext is never in the queue or a task read. Mark the field
  `"x-shift-secret": true` in your action schema so the builder offers the
  picker. Still never log config: the runner masks resolved values out of error
  strings and captured samples (`SubmitOpts.SecretValues` feeds the redactor in
  `runner/internal/service/service.go`), and it can only mask what it knows it
  gave you — anything you derive, encode or reformat is yours to keep quiet.

## Testing a connector

- **Unit-test actions directly** — they're plain structs (see
  `connectors/internal/httpconn/httpconn_test.go` with `httptest`).
- **Wire-test via `sdktest.Serve(t, connector)`** — runs your connector
  in-process over a real unix socket and returns an attached
  `*host.Process`; pull/push through it exactly as the runner will
  (see `sdk/sdktest/protocol_test.go` for the patterns, including error
  propagation assertions).
- The spawn path itself is covered by
  `connectors/launch_integration_test.go`; you don't need to re-test it.

## The compatibility gate (ADR-0047 §8)

ADR-0047 builds real machinery on the compatibility class a connector version
declares: §5's currency notices fold it across a span, and §9's bulk upgrade
tells an operator what crossing three releases will cost before they move
forty flows. All of that is only as good as the declaration underneath — and a
class chosen by a human at publish time, about a diff they wrote weeks
earlier, is the promise that rots first and quietly.

So it is checked. Every connector carries:

```go
func TestSurfaceStaysCompatible(t *testing.T) {
    sdktest.CheckSurface(t, httpconn.Connector(), "testdata/surface.json")
}
```

`testdata/surface.json` records the **last released** action surface —
identity, the class it shipped under, and the canonical descriptor.
`sdk/compat` diffs the current build against it and computes the smallest
honest class; the gate then enforces four rules:

1. **The declared class covers the computed one.** Declaring something
   *stronger* is always allowed — a publisher who knows a "compatible" change
   will surprise people has a real reason to say breaking.
2. **A changed surface moves the version.** A pin that resolves to a
   different shape is a pin that means nothing (§1).
3. **An unchanged surface may not claim a class.** §5 and §9 render breaking
   hops loudly; a false one spends attention that the real ones need.
4. **A released version's class is not rewritten.** A class describes a hop
   somebody already took.

How changes classify — config schemas are *studio metadata* (ADR-0018), never
enforced at run time, which is why a schema appearing cannot break a flow:

| Change | Class |
|---|---|
| Action removed, or its direction flipped | breaking |
| Config field removed, retyped, or newly required | breaking |
| Enum value dropped from a field's list | breaking |
| Field newly restricted to a fixed set of values | breaking |
| `x-shift-secret` dropped from a field | breaking |
| Config schema removed entirely | behaviour-change |
| Schema present but not an object schema (uncomparable) | behaviour-change |
| New action; new optional field; field relaxed to optional | compatible |
| Enum value added to a field's list | compatible |
| A field's fixed set of values dropped entirely | compatible |
| `x-shift-secret` newly added to a field | compatible |
| Config schema added where there was none | compatible |

The enum rules are not a nicety. Dropping a value invalidates every stored
config that used it, and without the check the connector ships looking
unchanged, because no field was added or removed. The reverse — a field losing
its fixed set — costs the studio its dropdown but no running flow, so it is
compatible and still reported rather than passing silently.

Marking a field secret is compatible in the same spirit: existing configs still
load, and the change moves a value toward the secret picker rather than away
from it. Dropping the marker is the breaking direction, because that is how a
credential ends up typed inline in a flow document.

The same comparison runs over the connection schema (ADR-0034) under the
location name `connection`, with the identical rules.

Nested properties are walked, so a required field three levels down is caught
— it breaks a flow exactly as hard as a top-level one.

**Set `Compat` on the connector** when you release: it is the publisher's own
statement, and it is deliberately *not* in the descriptor, whose canonical
bytes are hashed into the signed manifest (ADR-0018 parity).

To re-record after a legitimate change, review the diff and run:

```
SHIFT_UPDATE_SURFACE=1 go test ./connectors/internal/<x>conn/ -run TestSurface
```

**What the gate cannot see is behaviour.** No static check knows that an HTTP
source started following redirects. That is the honest boundary, and it is
exactly why §6 keeps `behaviour-change` as a human judgement the gate accepts
without proof.

## Host-side lifecycle (runner integration)

`host.Launch` → `*host.Process` → `.Source(action, config)` /
`.Sink(action, config)` adapters that satisfy `stream.Source`/`Sink` —
so a pipeline can't tell remote from local. `.Health(ctx)` probes
liveness; `.Close()` does Shutdown-RPC → 5 s grace → SIGKILL → reap +
socket-dir removal. Pooling/idle-reap/restart-backoff live in the
**runner's** connector pool (04-runner.md), not in `host`.

### Cold start: ~6 ms, and why it was ~1,025 ms

`Launch` **waits for the connector's socket to appear before the first
RPC** (`waitForSocket`), and configures gRPC's reconnect backoff for a
local UDS (`WithConnectParams`, 200 µs base) rather than the WAN default.

Without those, cold start was ~1.02 seconds — and constant to the
millisecond across runs, which is the tell that it was a fixed delay rather
than work. `grpc.NewClient` dials lazily, so the first `Handshake`
triggered the connection; the child had not yet bound its socket; that dial
failed; and **gRPC's default reconnect `BaseDelay` is one second**. Every
connector launch sat out a full second of backoff before a handshake that
takes microseconds. Measured 1,025 ms → ~6 ms.

Nothing was broken, which is why it survived: connectors worked, just
slowly. `TestColdStartIsNotGRPCBackoff` asserts a ceiling far below the old
figure so a reintroduced backoff fails the build.

Two subtleties worth preserving if this code is touched, both of which the
existing tests caught within minutes of being broken:

- `waitCh` delivers `cmd.Wait()` **once**. Both `waitForSocket` and
  `connect` watch it, so whichever reads it first must record it for the
  other. Swallowing it turns "connector exited before handshake" into a
  handshake timeout.
- Track the **fact** of exit (`Process.exited`) separately from its error
  (`exitErr`). A clean exit is still a failure to serve — `/usr/bin/true`
  exits 0 and never binds a socket — so branching on `exitErr != nil`
  silently reintroduces the hang for exactly that case.
