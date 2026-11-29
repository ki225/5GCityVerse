# On-prem NF image patches

## AMF and SMF build entry points

| Image | Upstream source to patch | Patch order | Matching upstream change |
| --- | --- | --- | --- |
| AMF | `free5gc/amf@d2020abc0a0853907ffe635ae4d1749400f07b0f`, exported by [prepare.py](../amf-upstream-image/prepare.py) | `amf-stale-context-map.patch`, `amf-membership-v1.patch`, `amf-oam-empty-array.patch` | [AMF PR #323](https://github.com/free5gc/amf/pull/323) for the OAM empty array |
| SMF | `free5gc/smf@2232d2992f204207e58830ac8ee55bf0cd832f92`, archived and checksum-pinned in the [Dockerfile](../smf-image/Dockerfile) | [onprem-deployed-baseline](../smf-image/patches/onprem-deployed-baseline.patch)、[session-qer-actuator](../smf-image/patches/session-qer-actuator.patch)、[no-operation-token](../smf-image/patches/no-operation-token.patch)、[session-ambr-authorization](../smf-image/patches/session-ambr-authorization.patch)、[path-cache-concurrency](../smf-image/patches/path-cache-concurrency.patch)、[managed-qos](../smf-image/patches/managed-qos.patch) | [SMF PR #290](https://github.com/free5gc/smf/pull/290) for path cache synchronization |

Use the [AMF build recipe](../amf-upstream-image/README.md) or the
[SMF image build instructions](../../../../infrastructure/onprem/README.md)
to build from these pins. For an edit to a patch in the table, start with a clean
export of the pinned commit, apply the preceding patches in order, then
regenerate the patch against that intermediate tree. Run the same image recipe
to check patch application and execute the regressions. When switching the
upstream pin, check which fixes the new commit already contains and rebase
any remaining patches before selecting the rebuilt image digest.

## 2026-10-15 live UDM correction

The live 100-UE rerun found the upstream UDM image still deployed. A UDR
authentication-subscription GET failed before its HTTP/2 connection was
established, leaving gen48 at 99 UEs. After cancelling and retiring that fleet,
the existing reviewed `udm-udr-auth-get-retry.patch` image was deployed:

`docker.io/cityverse/udm@sha256:c46ec013fb286c7ff61ed59998b0fda06a5a148cce34d9e5105732a98b77a810`.

The live `/free5gc/udm` SHA256 matches the build receipt:
`83df6d059a27a4ae26e3a2592faee09ab7c7778e068f5b59bf8fa87871adb3d9`.
The WSL inventory example and AI100 E2E preflight now pin this image. Gen50
registered all 100 UEs; gen52 exposed a separate AMF-to-AUSF authentication
POST connection failure, which this UDM patch does not address. The old live-rerun report and its test scripts have been retired; these paragraphs describe historical results.

## Current verification entry points

Local `_test.go` scripts and historical test launchers were removed. Image recipes no longer copy those files or select their deleted test names. Remaining build-time `go test` commands execute against the patched source packages. Recipe descriptors contain current input hashes; no new NF image build, deployment or live acceptance is claimed by this cleanup.
