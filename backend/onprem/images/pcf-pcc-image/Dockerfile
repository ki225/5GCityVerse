FROM golang@sha256:ea341baa9bd5ba6784f6d7161ace70544349a6242d54d34a0fbfd2c4d51c9d58 AS builder

WORKDIR /src
ADD --checksum=sha256:38d5a5f741e9527a7652c35c30825f15f4e43aab18420c2669ab26c93966e480 https://codeload.github.com/free5gc/pcf/tar.gz/df6c0daacbc7fe5f610f19665e169f013eb05721 /tmp/pcf.tar.gz
RUN tar -xzf /tmp/pcf.tar.gz -C /src --strip-components=1 \
    && rm /tmp/pcf.tar.gz \
    && go mod download && go mod verify

COPY dynamic-pcc.patch /tmp/dynamic-pcc.patch
RUN sed -i 's/\r$//' /tmp/dynamic-pcc.patch \
    && git apply /tmp/dynamic-pcc.patch \
    && go test -mod=readonly -p 1 ./internal/... \
    && CGO_ENABLED=0 go build -trimpath -mod=readonly -buildvcs=false -ldflags="-s -w" -o /out/pcf ./cmd

FROM free5gc/pcf:v4.2.2@sha256:b6208c82a02917cb6d620336d1245c00d875254e2c9bd28416c2e250a43453a4
LABEL org.opencontainers.image.source="https://github.com/free5gc/pcf" \
      org.opencontainers.image.revision="df6c0daacbc7fe5f610f19665e169f013eb05721" \
      io.cityverse.pcf.patch-revision="dynamic-pcc-v1"
COPY --from=builder /out/pcf /free5gc/pcf
