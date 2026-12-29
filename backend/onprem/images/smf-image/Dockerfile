FROM golang:1.26.2@sha256:7095ad02810845fa35d1fb090b8e57dd20dce4ca36b29b42951802350d2ec90e AS builder
ENV GOTOOLCHAIN=local GOMAXPROCS=2
WORKDIR /src
ADD --checksum=sha256:938b300c892d0c9ba0e3b7bcaa896a8a36206a71fe4ddf04c94733d5b1b7dea1 https://codeload.github.com/free5gc/smf/tar.gz/0488b5a20446d5df99e4e4abe7b4cc502ac99cc3 /tmp/smf.tar.gz
RUN tar -xzf /tmp/smf.tar.gz -C /src --strip-components=1 \
    && rm /tmp/smf.tar.gz \
    && go mod download && go mod verify

COPY managed/context/*.go /src/internal/context/
COPY managed/processor/*.go /src/internal/sbi/processor/
COPY managed/direct_selection.go managed/managed_qos.go /src/internal/sbi/
COPY patches/session-qer-actuator.patch patches/dynamic-pcc.patch patches/usage-report-metrics.patch /tmp/
# The upstream PFCP packages bind UDP 8805, so run them serially.
RUN sed -i 's/\r$//' /tmp/session-qer-actuator.patch /tmp/dynamic-pcc.patch /tmp/usage-report-metrics.patch \
    && git apply /tmp/session-qer-actuator.patch /tmp/dynamic-pcc.patch /tmp/usage-report-metrics.patch \
    && go test -mod=readonly -p 1 ./internal/context ./internal/pfcp/message ./internal/sbi/... -count=1 \
    && CGO_ENABLED=0 go build -trimpath -mod=readonly -buildvcs=false -ldflags="-s -w" -o /out/smf ./cmd

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=builder /out/smf /free5gc/smf
WORKDIR /free5gc
ENV F5GC_MODULE=smf
VOLUME ["/free5gc/cert", "/free5gc/config"]
ENTRYPOINT ["/free5gc/smf"]
LABEL org.opencontainers.image.source="https://github.com/free5gc/smf" \
      org.opencontainers.image.revision="0488b5a20446d5df99e4e4abe7b4cc502ac99cc3" \
      org.opencontainers.image.title="5GCityVerse free5GC SMF with dynamic PCC"
