# syntax=docker/dockerfile:1
FROM debian:bullseye-slim@sha256:70509c95d1857a3704c0a5d92ee2e0adac95f612a9386889d70760bfd7c1ebba AS builder
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
RUN printf '%s\n' \
    'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian/20260824T000000Z bullseye main' \
    'deb [check-valid-until=no] http://snapshot.debian.org/archive/debian-security/20260824T000000Z bullseye-security main' \
    > /etc/apt/sources.list \
    && apt-get update && apt-get install -y --no-install-recommends \
    g++=4:10.2.1-1 cmake=3.18.4-2+deb11u1 make=4.3-4.1 \
    libsctp-dev=1.0.18+dfsg-1 patch=2.7.6-7 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY source.tar category.patch /tmp/
RUN echo 'a029ae14970f8a554cedb430c32897012fdbee8688c28f233730b852eb1515da  /tmp/category.patch' | sha256sum -c - \
    && tar -xf /tmp/source.tar -C /src \
    && patch --batch --fuzz=0 -p1 < /tmp/category.patch \
    && cmake -S /src -B /build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build /build --target nr-ue -j 4

# Compatibility exception: inherit upstream runtime Config, user, commands and
# healthcheck exactly. This is NOT a root/capability hardening change.
FROM free5gc/ueransim:v4.0.1@sha256:4a6745b0c9f0c60173833f8bef89816324e84636e220917bdc682555a299e8ba AS runtime
LABEL cityverse.ueransim.source="1d1e154f869260b5e98f6905827b1bd9b8663afc" \
      cityverse.ueransim.patch="a029ae14970f8a554cedb430c32897012fdbee8688c28f233730b852eb1515da" \
      cityverse.ueransim.scope="ue-only-category-event-uncommissioned"
COPY --from=builder /build/nr-ue /ueransim/nr-ue
