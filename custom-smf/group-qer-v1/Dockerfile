FROM golang:1.25.5-bookworm@sha256:d9132cce84391efab786495288756d60e1da215b1f94e87860aeefc3d4c45b6d AS build

ARG SMF_COMMIT=f91c2cd4b2c78139050797b451f5e3dfc3b9047f
WORKDIR /src
RUN git clone https://github.com/ki225/smf.git . \
 && git checkout --detach "${SMF_COMMIT}" \
 && test "$(git rev-parse HEAD)" = "${SMF_COMMIT}"

# Keep the deployed authoritative inventory and UDM retry behavior, then add
# the exact SUPI QER endpoint. Both patches must apply without fuzz.
COPY smf-udm-sdm-get-retry.patch /tmp/smf-udm-sdm-get-retry.patch
COPY qer-onprem.patch /tmp/qer-onprem.patch
RUN git apply --check /tmp/smf-udm-sdm-get-retry.patch \
 && git apply /tmp/smf-udm-sdm-get-retry.patch \
 && git apply --check /tmp/qer-onprem.patch \
 && git apply /tmp/qer-onprem.patch \
 && go test -p 1 ./internal/context ./internal/pfcp/message ./internal/sbi/processor ./internal/sbi \
 && CGO_ENABLED=0 go build -trimpath -o /out/smf ./cmd

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/smf /free5gc/smf
ENTRYPOINT ["/free5gc/smf"]
