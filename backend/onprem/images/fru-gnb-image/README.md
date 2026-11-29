# Pinned gNB service-slice capability

Builds FreeRAN commit `f5f7848585d69dabe2e2023de388833bb80e6581` with a real
multi-slice NG Setup list. This is a gNB-only artifact: do not select it for UE
Pods. The separately commissioned UE image remains unchanged.

## Configuration and scope

```yaml
gnb:
  snssaiList:
    - {sst: "1", sd: "000001"}
    - {sst: "2", sd: "000002"}
    - {sst: "3", sd: "000003"}
```

The list has 1–1024 unique entries; SST is a decimal string in 0–255 and SD is
exactly six hexadecimal digits. SD-absent S-NSSAI is **unsupported by this
adapter**, not forbidden by 3GPP. Canonicalization removes SST leading zeros
and lowercases SD before duplicate detection. Empty/null lists and simultaneous
singular/list keys are rejected. The CLI uses strict YAML loading to reject
duplicate/unknown keys, then retains upstream non-slice validation.

Legacy `gnb.snssai` migrates explicitly to a one-entry list and logs a deprecation
warning when starting; validation-only output marks `legacySingular: true`.
Console results always expose `snssaiList`; the singular response field is
present only when the list has one entry. Multi-slice does not mean multiple
PLMNs, tracking areas, UE sessions, or live successful slice admission.

## Reproducible offline build

Requires Linux amd64, Python 3, Git, exact Go 1.25.5, its module cache, a local
source repository containing the pinned commit, and the already cached base OCI
manifest `sha256:be15100a4ce6fa74161ee982657d3f61ff4438b11378160992a7b09a32682228`.

```bash
python3 backend/onprem/images/fru-gnb-image/build.py \
  --source-repo /absolute/path/to/free-ran-ue \
  --base-oci /absolute/path/to/gnb-base.oci.tar \
  --base-sha256 <approved-archive-checksum> \
  --go /absolute/path/to/go1.25.5/bin/go \
  --module-cache /absolute/path/to/go/pkg/mod \
  --output /absolute/path/to/new-output-directory
```

No import, push, rollout, restart, or cluster mutation is performed. Output must
not exist. The recipe sets GOROOT for the selected toolchain (ignoring a stale
shell GOROOT), extracts exactly the pinned Git commit, and applies the ordered,
SHA-256-pinned patches: NGAP identity guard, initial NAS read length, bounded
PDU completion, ordered uplink, then service slices. Existing transport fixes
are not silently lost when replacing the binary. The base layers and config are
verified and retained; replacing its binary does not inherit unlisted historical
binary-only fixes.

Validation includes module verification, the Go gNB/model/cmd suite, YAML through
the upstream non-slice validator and constructor to NGAP encode/decode at 1, 3
and 1024 slices, invalid/duplicate configuration cases, and the built executable's
real CLI. The CLI is explicitly offline:

```bash
/path/to/free-ran-ue gnb --validate-config --config /path/to/gnb.yaml
```

`--validate-config` reports canonical slices and
`cityverse.free-ran-gnb.snssai-list/v1` only after validation; it opens no network
sockets. This validates configuration handling, **not** a live NG Setup exchange.

Outputs: `free-ran-ue-service-slices.oci.tar`, `build-receipt.json`, verbose Go
test logs, module/build logs, and executable positive/negative fixtures. The
receipt pins manifest, binary, source, patch chain and recipe checksums; includes
`capabilities`, `testsPassed`, `capabilityProof`, `imported: false`, and
`deployed: false`. `patchSha256` is a `sha256:`-prefixed checksum. Use the actual
receipt manifest digest; never alias an unrelated image to that digest. A Helm
capability receipt verifies a configuration claim, not running image identity
or protocol readiness; runtime observations remain necessary.

## Remaining registration-only dependency

The pinned UE `Ue.Start` still unconditionally establishes PDU after registration.
Moreover, the retained gNB bounded-PDU patch expects completion within 40 seconds
of N1 acceptance. Bootstrap registration-only needs a separate, coordinated UE
and gNB lifecycle change before live A04/A05 can pass. This multi-slice
artifact does not claim to implement that change, session-preserving HA, or live
UE registration/PDU/traffic validation.
