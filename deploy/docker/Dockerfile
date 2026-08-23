# SHIFT bundle images (M4b "just runs"). One multi-stage file, three
# targets: hubd, runnerd, tools (bootstrap + connectors + consign).
#   docker build -f deploy/docker/Dockerfile --target hubd -t shift/hubd .
#
# Every base below is pinned by digest (tag@sha256:…), resolved 2026-08-23.
# The tag stays in the reference for readability — Docker resolves the digest
# and ignores the tag, so the tag is a comment that cannot lie about which
# image it names. A bare tag is mutable: the same Dockerfile would produce a
# different image tomorrow, and the release-tier Trivy scan would then be a
# statement about an image nobody ships. Refresh with `crane digest <image>`;
# see docs/dev/08-release-ops.md (issue #9) for the checklist.
FROM golang:1.26-alpine@sha256:28d89ee9cc0ff9fec75c82ca201e6bf7fdf9a679d4b7b24dfa04f2bb766bb468 AS build
WORKDIR /src
# The whole workspace: go.work resolves cross-module replaces.
COPY . .
ARG VERSION=dev
ENV CGO_ENABLED=0
RUN go build -ldflags "-X github.com/aaron-au/shift/pkg/buildinfo.Version=${VERSION}" \
      -o /out/hubd            github.com/aaron-au/shift/hub/cmd/hubd && \
    go build -ldflags "-X github.com/aaron-au/shift/pkg/buildinfo.Version=${VERSION}" \
      -o /out/runnerd         github.com/aaron-au/shift/runner/cmd/runnerd && \
    go build -ldflags "-X github.com/aaron-au/shift/pkg/buildinfo.Version=${VERSION}" \
      -o /out/gatewayd        github.com/aaron-au/shift/gateway/cmd/gatewayd && \
    go build -o /out/shift-bootstrap     github.com/aaron-au/shift/hub/cmd/shift-bootstrap && \
    go build -o /out/shift-consign       github.com/aaron-au/shift/connectors/cmd/shift-consign && \
    go build -o /out/shift-connector-gen  github.com/aaron-au/shift/connectors/cmd/shift-connector-gen && \
    go build -o /out/shift-connector-http github.com/aaron-au/shift/connectors/cmd/shift-connector-http && \
    go build -o /out/shift-connector-sftp github.com/aaron-au/shift/connectors/cmd/shift-connector-sftp && \
    go build -o /out/shift-connector-fs  github.com/aaron-au/shift/connectors/cmd/shift-connector-fs && \
    go build -o /out/shift-connector-soap github.com/aaron-au/shift/connectors/cmd/shift-connector-soap && \
    go build -o /out/shift-connector-smtp github.com/aaron-au/shift/connectors/cmd/shift-connector-smtp && \
    go build -o /out/shift-connector-db   github.com/aaron-au/shift/connectors/cmd/shift-connector-db && \
    go build -o /out/shift-connector-s3   github.com/aaron-au/shift/connectors/cmd/shift-connector-s3 && \
    go build -o /out/shift-connector-azureblob github.com/aaron-au/shift/connectors/cmd/shift-connector-azureblob && \
    go build -o /out/shift-connector-amqp github.com/aaron-au/shift/connectors/cmd/shift-connector-amqp && \
    go build -o /out/shift-connector-ftp  github.com/aaron-au/shift/connectors/cmd/shift-connector-ftp && \
    go build -o /out/shift-connector-redis github.com/aaron-au/shift/connectors/cmd/shift-connector-redis && \
    mkdir /out/empty

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS hubd
COPY --from=build /out/hubd /usr/local/bin/hubd
# Third-party attribution must accompany the distribution (Apache-2.0 s4(d)).
COPY LICENSE NOTICE /usr/local/share/shift/
ENTRYPOINT ["/usr/local/bin/hubd"]

# runnerd needs a writable connector cache + scratch; distroless static,
# nonroot (uid 65532). The cache dir ships in the image owned by nonroot
# so the named volume inherits that ownership on first mount.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS runnerd
COPY --from=build /out/runnerd /usr/local/bin/runnerd
COPY LICENSE NOTICE /usr/local/share/shift/
COPY --from=build --chown=nonroot:nonroot /out/empty /var/lib/shift
VOLUME ["/var/lib/shift"]
ENTRYPOINT ["/usr/local/bin/runnerd"]

# gatewayd is the one image that may sit in a DMZ, so it carries the least:
# a single static binary on distroless, no connectors, no cache dir, no
# writable volume, and nothing that could resolve a secret. That is the image
# equivalent of the module boundary depguard already enforces.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS gatewayd
COPY --from=build /out/gatewayd /usr/local/bin/gatewayd
COPY LICENSE NOTICE /usr/local/share/shift/
ENTRYPOINT ["/usr/local/bin/gatewayd"]

# tools: the bootstrap one-shot plus everything it publishes. Runs as
# the same uid as the distroless services (65532) so the material it
# writes into the bootstrap volume (0600 KEK, certs, tokens) is readable
# by hubd/runnerd and by nothing else.
FROM alpine:3.22@sha256:14358309a308569c32bdc37e2e0e9694be33a9d99e68afb0f5ff33cc1f695dce AS tools
COPY --from=build /out/shift-bootstrap /out/shift-consign \
     /out/shift-connector-gen /out/shift-connector-http /out/shift-connector-sftp \
     /out/shift-connector-fs /out/shift-connector-soap /out/shift-connector-smtp \
     /out/shift-connector-db /out/shift-connector-s3 /out/shift-connector-azureblob \
     /out/shift-connector-amqp /out/shift-connector-ftp /out/shift-connector-redis /usr/local/bin/
COPY LICENSE NOTICE /usr/local/share/shift/
RUN mkdir -p /bootstrap && chown 65532:65532 /bootstrap
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/shift-bootstrap"]
