FROM golang:1.26.2@sha256:7095ad02810845fa35d1fb090b8e57dd20dce4ca36b29b42951802350d2ec90e AS builder
ENV GOTOOLCHAIN=local GOMAXPROCS=2
WORKDIR /src
ADD --checksum=sha256:8cb097bd3e00e0cdbbfe4ac68697e49f8647bc9e47c27b4e24cccda42ab37503 https://codeload.github.com/free5gc/pcf/tar.gz/9103d58dccfdd3204c530e96b02ccb183d04cff3 /tmp/pcf.tar.gz
RUN tar -xzf /tmp/pcf.tar.gz -C /src --strip-components=1 \
    && rm /tmp/pcf.tar.gz \
    && go mod download && go mod verify

COPY dynamic-pcc.patch /tmp/dynamic-pcc.patch
RUN sed -i 's/\r$//' /tmp/dynamic-pcc.patch \
    && git apply /tmp/dynamic-pcc.patch \
    && go test -mod=readonly -p 1 ./internal/... \
    && CGO_ENABLED=0 go build -trimpath -mod=readonly -buildvcs=false -ldflags="-s -w" -o /out/pcf ./cmd

FROM free5gc/pcf:v4.3.1@sha256:8777ef31f1926ffe65b48372a27630c501cf3ecb4921ba2a44e79ad7483136ae AS upstream

# Keep tini and the shell used by Helm probes. Certificates come from the
# deployment, so no upstream sample key or build receipt enters any layer.
FROM scratch AS runtime
COPY --from=upstream /bin/ /bin/
COPY --from=upstream /lib/ /lib/
COPY --from=upstream /etc/ /etc/
COPY --from=upstream /usr/ /usr/
COPY --from=upstream /sbin/tini /sbin/tini
WORKDIR /free5gc
ENV F5GC_MODULE=pcf
EXPOSE 8000/tcp
VOLUME ["/free5gc/cert", "/free5gc/config"]
CMD ["/sbin/tini", "--", "./pcf"]
LABEL org.opencontainers.image.source="https://github.com/free5gc/pcf" \
      org.opencontainers.image.revision="9103d58dccfdd3204c530e96b02ccb183d04cff3" \
      io.cityverse.pcf.capability="dynamic-pcc-v1"
COPY --from=builder /out/pcf /free5gc/pcf
