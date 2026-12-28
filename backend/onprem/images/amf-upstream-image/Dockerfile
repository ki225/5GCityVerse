ARG RUNTIME_IMAGE=free5gc/amf:v4.3.1@sha256:13fc25a8807a50c8ad1095be0415b9f966426308153021bb414532dc749d875b
FROM golang:1.26.2@sha256:7095ad02810845fa35d1fb090b8e57dd20dce4ca36b29b42951802350d2ec90e AS builder
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOMAXPROCS=2
COPY source/go.mod source/go.sum ./
COPY modules-cache/ /go/pkg/mod/cache/download/
RUN go mod download && go mod verify
COPY source/ ./
RUN CGO_ENABLED=1 go test -race -p 1 ./internal/context ./internal/sbi -run 'TestMembership' -count=1 -timeout=180s \
    && go test -p 1 ./internal/sbi/consumer ./internal/context ./internal/gmm/common ./pkg/factory ./internal/ngap -count=1 -timeout=180s \
    && go build -p 1 -trimpath -buildvcs=false -ldflags="-X github.com/free5gc/util/version.VERSION=v4.3.1-cityverse-membership -X github.com/free5gc/util/version.COMMIT_HASH=c4da2f5652debb645bb9c665ce58c0dd546251d5" -o /out/amf ./cmd

FROM ${RUNTIME_IMAGE} AS upstream

# Keep tini and the shell used by Helm probes. Certificates come from the
# deployment, so no upstream sample key or build receipt enters any layer.
FROM scratch AS runtime
COPY --from=upstream /bin/ /bin/
COPY --from=upstream /lib/ /lib/
COPY --from=upstream /etc/ /etc/
COPY --from=upstream /usr/ /usr/
COPY --from=upstream /sbin/tini /sbin/tini
WORKDIR /free5gc
ENV F5GC_MODULE=amf
EXPOSE 8000/tcp
VOLUME ["/free5gc/cert", "/free5gc/config"]
CMD ["/sbin/tini", "--", "./amf"]
LABEL org.opencontainers.image.source="https://github.com/free5gc/amf" \
      org.opencontainers.image.revision="c4da2f5652debb645bb9c665ce58c0dd546251d5" \
      io.cityverse.amf.scope="upstream-v4.3.1-plus-cityverse-membership-and-n1-id" \
      io.cityverse.amf.membership="cityverse.amf-membership/v1"
COPY --from=builder /out/amf /free5gc/amf
