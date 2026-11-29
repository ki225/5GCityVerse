# Explicit registration-only native runtime v1

This recipe builds pinned upstream `f5f7848585d69dabe2e2023de388833bb80e6581` with the gNB transport and service slice patches, resident UE registration, membership, slice authorization and serving-cell identity. It produces the paired binary, native test results, CLI checks and an OCI archive.

Each gNB serves one NR cell. Initial UE Message, Uplink NAS Transport and UE Context Release Complete encode the configured gNB ID in the high bits of the 36-bit NR Cell Identity and assign local cell number 1. The four-city fixtures round-trip IDs `000351` through `000354` through the NGAP encoder and decoder for all three messages.

## Implemented native contract

- `ue-managed` is one resident UE, completing real NAS registration without invoking PDU establishment, dataplane connection, TUN creation, or application traffic. The old `ue` command remains the explicit **legacy immediate-PDU** mode; never use it as a registration-only fallback.
- Required flags: `--config`, `--socket`, `--registration-timeout-ms`, `--control-timeout-ms`, `--stop-timeout-ms`. No timeout policy defaults. `--validate-config` runs strict YAML/upstream validation and service authorization checks without network operations.
- UE YAML requires `ue.authorizedServices: [{dnn: internet, sst: 1, sd: "000001"}, ...]`. The first activation may choose any explicitly authorized tuple. SST is 0–255; SD must be six lowercase hex digits. SD absence, NR-DC, skipped TUN setup and more than one PDU session are unsupported. An existing active/unknown session cannot be changed into another service by this adapter.
- Registration requests the sorted, deduplicated S-NSSAI set from **all** authorized services (1–8 distinct slices; multiple DNNs on a slice count once), both initially and inside SecurityModeComplete. A technical access-service default cannot reduce this set. RegistrationAccept must contain exactly that full Allowed NSSAI set: missing, partial, duplicate, malformed, rejected or mapped/roaming encodings fail closed. Only the non-roaming SST+three-byte-SD encoding is supported.
- `cityverse.ue-nssai-authorization/v1` is a mandatory additional image capability. Control status includes `requestedNssai`, `allowedNssai`, and `sliceAuthorizationVerified`, bound to the native incarnation and revision. Only successful current registration sets verification; starting another registration, rejection, transport failure or stop clears it. An earlier procedure cannot publish over a newer revision. Older membership-only artifacts are rejected before executable admission.
- The existing `ue.pduSession` stanza is still required by the upstream validator but does not create a session or restrict the authorized first choice. Activation sets its parameters only after identity, authorization and revision checks.
- gNB YAML must explicitly set `gnb.pduLifecycleMode: deferred` and `gnb.pduCompletionTimeoutMilliseconds`. A registered idle UE has no PDU deadline; the completion timer begins when its first post-registration NAS message arrives. Empty mode is legacy compatibility, not deferred capability. A registration-only deregistration can release context without becoming PDU-ready.
- Control is HTTP over an owned private Unix socket, not a TCP API: parent directory0700, socket0600, no existing socket reuse, no symlink path/ancestor or foreign-owner acceptance. `/v1/status` is read-only. `/v1/activate` is strict JSON with exactly `supi`, `incarnation`, `operationId`, `expectedRevision`, `dnn`, `sst`, `sd`, `timeoutMilliseconds`; duplicate, missing, null and unknown fields fail.
- `ue-control status|activate --socket PATH --timeout-ms N` uses that socket; activation JSON is stdin. A random process incarnation fences restart replay. Exact operation replay returns current state, including unknown, without retransmitting NAS. Different operations after the first are rejected. Revision is compare-and-swap. Loss/timeout does not become absence and never triggers automatic re-registration or session reconstruction.
- Native `Stop` is explicit process retirement, with real NAS deregistration ACK and nil-safe inactive dataplane cleanup. Missing ACK is `unknown`, never a claimed successful detach. It does not prove AMF/SMF/PFCP absence.

## Backend boundary

`GET /api/gnb/ue-membership` provides `cityverse.ran-membership/v1` evidence for
both RAN and Xn UE pools, including anonymous/malformed identities as in-flight.
The `atomic-membership` envelope includes UUID boot epoch, monotonic revision,
UTC observation time, access/PLMN/gNB scope, sorted unique SUPIs, member/context
counts and in-flight count. It does not claim atomic protocol/session projection.
Pool membership and identity publication share a lock; stale owner removal uses
CAS. SUCI parsing handles two- and three-digit MNC and fails closed without a panic.
Recipe gates run real HTTP-route, anonymous/malformed identity, stale replacement,
concurrent RAN/Xn publication/removal and snapshot tests under Go's race detector.
Old gNB binaries do not acquire this capability merely through configuration.

`domain/evidence/registration.py` defines the immutable profile, strict compiler-document decoder, and independent readiness contract. `registration-profile.schema.json` is its canonical external shape. `registration_transport.py` fences Pod UID/container/restart/image/native incarnation around status/activation and uses typed final-guarded mutation. `registration_driver.py` provides `ResidentFreeRanKubeadmDriver`, explicitly separate from legacy round-owned driver.

The new driver requires trusted artifact admission, final mutation guard, a versioned external identity mapping, per-SUPI allowlists and all four budgets. There are no deployed policy defaults. A profile is not image proof: admission must independently bind the exact OCI bytes/build receipt. The schema does not resolve city UE IDs or credentials; the compiler must provide that explicit external mapping and retain its version.

Resident Pods cannot be deleted, replaced, signalled or deregistered through normal scenario cleanup, including prepared-mutation paths. Population retirement requires a separate commissioned adapter and currently blocks. Local registered state alone is not readiness: fresh independent AMF/RAN proof is required; bootstrap additionally needs a complete zero-session SMF census. Native `active` is not full PDU-ready; independently correlated SMF/PFCP/data-path proof is still required.

## Reproduce offline

Use an existing exact source repository, existing Go1.25.5 linux/amd64 toolchain/module cache, and the checked base archive. The recipe sets `GOPROXY=off`, `GOSUMDB=off`, `GOTOOLCHAIN=local`, and readonly modules; missing dependencies fail rather than fetch.

```bash
python3 backend/onprem/images/fru-registration-image-v1/build.py \
  --source-repo .tmp/t01-implementation/free-ran-multislice-source \
  --base-oci .tmp/t01-implementation/gnb-base-reexport.oci.tar \
  --base-sha256 6f503ed6a10b0e86de5e04e190d0f5570dca71ee84d3547ddfdef96ade019b6d \
  --go /home/kiki/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.25.5.linux-amd64/bin/go \
  --module-cache /home/kiki/go/pkg/mod --output /absolute/new-output
```

Source evidence uses a controlled NAS peer through the production registration function: AKA challenge/response, SecurityMode, RegistrationComplete/configuration update, zero unsolicited PDU bytes, explicit selected DNN/S-NSSAI encoded in UL NAS, rejection/unknown, duplicate suppression, and actual deregistration ACK/non-ACK. Downlink test NAS is plain encoding; this is not end-to-end integrity/security validation. The old-registration deadline test uses a three-hour-old acceptance timestamp, not a three-hour live run. Successful activation state/concurrency is unit-tested with a callback; full successful PDU/TUN/traffic requires live acceptance.

## Not completed / commissioning dependencies

1. Formal bootstrap composition supplies the compiler profile and verified artifact; missing mode/profile/mapping/budgets blocks without falling back to `ue`. This offline recipe does not execute that deployment.
2. Scenario end/handoff may stop apps, not the resident UE process. Native per-UE mode uses the commissioned exact identity mapping; this recipe does not independently prove live subscription adoption.
3. For a submitted city demand whose service authorizes PDU creation, the scenario coordinator journals the SMF admission and the exact `UE_SESSION_ACTIVATE` request. Dispatch checks the current Pod UID, serving gNB, UE incarnation, revision and submitted service, then reads back the installed PDU. The native image tests cover the UE side of that sequence. The deployment walkthrough exercises the full route.
4. Independent AMF/RAN/complete SMF census remains necessary. Local native status alone is not full registration or session evidence; offline peer tests are not a live census.
5. gNB deferred values/new-image admission and paired UE/gNB rollout remain unperformed. Offline OCI packaging is not container runtime or live protocol testing.
6. Multi-session, active session migration/reconstruction, live HA and application throughput remain unverified/unsupported by this patch. No full A04/A05 claim.
