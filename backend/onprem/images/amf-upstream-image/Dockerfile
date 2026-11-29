ARG RUNTIME_IMAGE=cityverse/amf:02675d94-cas-34ccdeeb
FROM golang:1.26.2@sha256:7095ad02810845fa35d1fb090b8e57dd20dce4ca36b29b42951802350d2ec90e AS builder
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2
COPY source/go.mod source/go.sum ./
COPY modules-cache/ /go/pkg/mod/cache/download/
RUN go mod download && go mod verify
COPY source/ ./
RUN CGO_ENABLED=1 go test -race -p 1 ./internal/context ./internal/gmm/common ./internal/sbi -run 'TestMembership|TestCityverse' -count=1 -timeout=180s \
    && go test -p 1 ./internal/sbi/processor -run '^TestOAMRegisteredUEContextJSONShape$' -count=1 -timeout=180s \
    && go test -p 1 ./internal/sbi/consumer ./internal/context ./internal/gmm/common ./pkg/factory ./internal/ngap -count=1 -timeout=180s \
    && go build -p 1 -trimpath -buildvcs=false -ldflags="-X github.com/free5gc/util/version.VERSION=upstream-d2020abc-cityverse-cas -X github.com/free5gc/util/version.COMMIT_HASH=d2020abc0a0853907ffe635ae4d1749400f07b0f+cas34ccdeeb" -o /out/amf ./cmd \
    && go version -m /out/amf > /out/go-build-info.txt \
    && go list -m -json all > /out/go-modules.json

# Preserve deployed runtime USER, command, certificates and config directories.
# This is a source upgrade, not a UID/healthcheck/runtime-layout migration.
# This local-only base has no registry RepoDigest. build.py verifies its exact
# Docker configuration ID before the default local-image-store builder runs.
FROM ${RUNTIME_IMAGE} AS runtime
LABEL org.opencontainers.image.source="https://github.com/free5gc/amf" \
      org.opencontainers.image.revision="d2020abc0a0853907ffe635ae4d1749400f07b0f" \
      io.cityverse.amf.cas-sha256="34ccdeebf197727bd7246de084836a8cf149c088ae950e13f94598c718cc45e4" \
      io.cityverse.amf.upstream-nrf-fix="PR242" \
      io.cityverse.amf.scope="pinned-upstream-main-plus-cityverse-cas-membership-and-oam-empty-array" \
      io.cityverse.amf.membership="cityverse.amf-membership/v1"
COPY --from=builder /out/amf /free5gc/amf
COPY --from=builder /out/go-build-info.txt /out/go-modules.json /usr/share/cityverse-amf/
COPY source-receipt.json /usr/share/cityverse-amf/source-receipt.json
