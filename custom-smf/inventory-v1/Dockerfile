FROM golang:1.25.5-bookworm@sha256:d9132cce84391efab786495288756d60e1da215b1f94e87860aeefc3d4c45b6d AS build

ARG SMF_COMMIT=2232d2992f204207e58830ac8ee55bf0cd832f92
WORKDIR /src
RUN git clone https://github.com/free5gc/smf.git . \
 && git checkout --detach "${SMF_COMMIT}" \
 && test "$(git rev-parse HEAD)" = "${SMF_COMMIT}"
COPY smf-inventory.patch /tmp/smf-inventory.patch
RUN git apply --check /tmp/smf-inventory.patch \
 && git apply /tmp/smf-inventory.patch \
 && go test ./internal/context ./internal/sbi/processor ./internal/sbi \
 && CGO_ENABLED=0 go build -trimpath -o /out/smf ./cmd

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/smf /free5gc/smf
ENTRYPOINT ["/free5gc/smf"]
