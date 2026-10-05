# NRF 200 update ID preservation

The pinned NRF persists NF profiles. On a core restart, registering the same
stable NF ID returns HTTP 200 with no `Location`. Upstream AUSF and AMF used
the ID parsed from `Location` unconditionally, replacing their valid local ID
with an empty string. The next UE authentication request then sent an empty
`ausfInstanceId` or `AmfInstanceId` and UDM rejected it with HTTP 400.

Apply `ausf-nrf-200-id.patch` to free5GC AUSF v1.4.3 (`44dd406a`) and
`amf-nrf-200-id.patch` to the existing CityVerse CAS+AMBR+NSSF AMF source
(`02675d949f207a95379af458c7e80fabe802d728` plus those reviewed changes).
Both patches retain the configured stable ID when NRF returns no new ID;
non-empty IDs from HTTP 201 are still accepted.

Initial, digest-pinned overlays built from these sources:

- AUSF: `docker.io/cityverse/ausf@sha256:91e0a48f7ed5f8764533b892b552d372e7e7b987fc9d7c52749c64d1e5252777`
- AMF: `docker.io/cityverse/amf@sha256:5b8b8ba320b8b63166494f8567af70e7239dfee8d2a0e920d328f73f5d514247`

The 250-UE retest exposed a separate AMF T3560 race: the local UE could send
Authentication Response before AMF assigned the timer, and that late timer
would later remove an already registered UE (leaving its SMF/UPF session).
`amf-t3560-pre-downlink.patch` arms Authentication and Security Mode timers
before sending NAS. It is layered on the NRF-ID-fixed AMF; the resulting live
digest is `docker.io/cityverse/amf@sha256:d9b68b3d5d137e1d801c51bce39f87f89633a5f14cd1454b005cfa2066c3b0cd`.

UDM NRF discovery GET also had a transient HTTP/2 connection-establishment
failure at 250 UE. `udm-nrf-discovery-retry.patch` applies to UDM v1.4.3
(`630da428`), retrying only that transport error twice with short delays;
semantic NRF responses are not retried. The deployed immutable UDM digest is
`docker.io/cityverse/udm@sha256:3acc3f32cd70dbd5e7bf196445969ac56e281d91255bd6f9d16244264e4c69a5`.

The lab inventory selects the final AMF/UDM digests below and the AUSF digest
above. Image build receipts and test
sources are retained under `.cache/free-ran-ue-preflight/diagnostics/ausf-nrf-id`
and `.cache/free-ran-ue-preflight/diagnostics/amf-nrf-id`.
The subsequent AMF and UDM build receipts and test sources are under
`.cache/free-ran-ue-preflight/diagnostics/amf-timer-fix` and
`.cache/free-ran-ue-preflight/diagnostics/udm-nrf-retry`.

The next 100-UE run revealed an independent SMF-to-UDM SDM GET HTTP/2
connection-establishment failure. `smf-udm-sdm-get-retry.patch` applies after
the existing `custom-smf/inventory-v1/smf-inventory.patch` on pinned SMF
`2232d299`; it retries only that transport error on the idempotent GET.
The resulting inventory-v2 SMF binary is layered on the deployed image as
`docker.io/cityverse/free5gc-smf@sha256:9f221da946c513842d68e0bfb32effcfc9159a6d99a60aa74d847ff0640c398a`.
Build receipt and test source:
`.cache/free-ran-ue-preflight/diagnostics/smf-sdm-retry`.

Earlier UDM logs also showed an HTTP/2 connection-establishment failure on
the idempotent UDR authentication-status PUT. Layer
`udm-udr-auth-put-retry.patch` after `udm-nrf-discovery-retry.patch` on UDM
v1.4.3. The final UDM digest, including both bounded transport retries, is
`docker.io/cityverse/udm@sha256:08e37bd4f030e91d88a54aaba66f97cb5cf88ca87a39af6ce6778aba15bf5397`.
Build receipt and test source: `.cache/free-ran-ue-preflight/diagnostics/udm-auth-retry`.

The next 100-UE run exposed AMF-to-NRF AUSF discovery failing with the same
HTTP/2 connection-setup error. Layer `amf-nrf-discovery-retry.patch` after the
AMF timer patch; it retries only that error on the idempotent NRF GET. Final
AMF digest: `docker.io/cityverse/amf@sha256:2cbb81d389c899b24690ba3f8de175a7a5f4e7160a163c6b109dfcbf1efaefd6`.
Build receipt and test source:
`.cache/free-ran-ue-preflight/diagnostics/amf-nrf-discovery-retry`.
