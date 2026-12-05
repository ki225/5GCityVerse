# Registration pair admission (offline scope)

The metre-city infrastructure-only example selects a deferred nativePair and
has a count of zero. A positive UE population requires an explicitly configured
private registration profile and budgets.
The current accepted population is the first **20** deterministic identities
from the existing commissioned roster, subject to exact private adoption.
Preserve the original 100-UE roster/history; do not rewrite its binding in place.
Zero/three UE fixtures are generic tests, not this deployment's acceptance test.

`cityverse.helm-adapter/v1` may include a typed `nativePair`:

```yaml
nativePair:
  adapterVersion: cityverse.native-pair/registration-v1
  image: registry/repository@sha256:<approved immutable manifest>
  pduLifecycleMode: deferred
  pduCompletionTimeoutMilliseconds: <explicit approved integer, 1..86400000>
  registrationProfile: <private cityverse.native-registration-profile/v1 document>
```

For positive UE count, the private profile is mandatory: image must match,
authorization count must equal the declared population, each authorized service
must belong to the city catalog, and the existing strict decoder checks
all four budgets, identity mapping version, SUPI/service uniqueness and types.
This does **not** establish an actual UE-ID/SUPI/credential mapping: bootstrap
commissioning must independently bind and adopt that exact private mapping.
Zero count omits the registration profile and never asserts UE success.

The compiler publishes only a profile digest, budgets and count, not the SUPI
roster. `bootstrap.gnbConfiguration` is the single full RAN configuration
used by Helm and read-only evidence. Configuration and runtime-profile revisions
are attached to the RAN Pod and compared with the selected city configuration.
Changes are validated without manual source-code or configuration hash approval.

## Trust and version boundaries

The selected city paths (see [INPUTS.md](../city_compiler/reference/INPUTS.md)) and local
artifact directory are required. A Helm ConfigMap receipt or `imageVerified`
boolean cannot replace actual configuration and binary capability checks.

`CITYVERSE_GNB_ARTIFACT_DIR` selects the local artifact. Manually approved
receipt/test hashes are no longer required; image integrity and actual offline
capability checks remain mandatory.
The pair adapter selects the registration recipe before reading its receipt:
eight exact patches, registration builder/checker, pinned upstream commit/base,
complete source/recipe/OCI blob/descriptor/layer/diffID census, archive/binary
hash and trusted tests. Only then does it copy verified OCI binary bytes to a
temporary directory and invoke **offline validate-config** for gNB and UE.
No OCI command/entrypoint is executed; no image is imported or started.

The v3 `fru-gnb-image` recipe remains historical multi-slice-only verification.
It is permitted in an explicitly nondeploying preview, not a deferred
bootstrap. The current `fru-registration-image-v1` recipe adds
`fru-registration-v1.patch`, `fru-membership-v1.patch` and
`fru-registration-nssai-v1.patch`. It must advertise registration-only,
multi-slice, deferred-PDU, RAN membership and UE NSSAI authorization capabilities.
A second reviewed pair profile, `REGISTRATION_PAIR_UL_TNL`, is the first plus the
`fru-gnb-per-session-ul-tnl.patch` (sha256 pinned in `artifact_profiles.py`) and the
`cityverse.free-ran-gnb.per-session-ul-tnl/v1` capability. The verifier picks the profile
by exact match of the receipt mode and capability list against these two known profiles;
each profile accepts only its own patch and capability sets, so a receipt with an unknown
patch, a missing or extra capability, or a different patch hash is rejected.
These adapters do not modify existing artifacts.
The offline status is `offline_pair_capability_verified`, never liveReady.

`CITYVERSE_OFFLINE_PREVIEW=1` selects uncommissioned offline inspection only;
it is not deployment authorization. The normal post-render mode requires the
complete pair and selected city inputs. A pair with invalid artifact integrity
or configuration still fails, and the post-renderer emits no YAML on
failure. Removing a pair to obtain legacy behavior is not a valid rollback.
Raw Helm can be invoked without any post-renderer or with the preview environment;
this local CLI is not a cluster admission policy or a hostile-operator boundary.
The bootstrap actuator must invoke normal admission and must never forward a
preview result as deployable. This batch does not implement that live actuator.

## Activation, rollback and evidence

UE `ue-managed` registers without creating a PDU session. A later explicitly
authorized activation selects one service, at most one PDU per resident UE
process. gNB `deferred` starts its PDU-completion deadline only on post-registration
NAS, not while a registered UE is idle. The four UE budgets and gNB timeout are
independent explicit inputs; this document does not approve numerical values.

Rolling back an image/configuration requires a separately commissioned matching
pair and valid configuration. A legacy `ue` command creates a PDU immediately and
must not be substituted for `ue-managed`. No adapter claims session-preserving
rollback or HA. Normal scenario end retains valid registration/PDU; application
cleanup is a different lifecycle and is not implemented by this admission gate.

The read-only multi-slice adapter compares the entire unique canonical
S-NSSAI list, complete expected configuration, selected cell/service catalog,
Pod namespace/UID/container/image/restart incarnation, sealed main command/mount,
revision annotations, owned Service selector and reciprocal SCTP associations.
Its existing reader retains timestamp bounds and before/after incarnation fences.
Missing lists, legacy-only singular fields, wrong versions, stale/incomplete or
unowned data are unavailable, not success. The single-slice compatibility API
field is accepted only when it agrees with the complete one-element list.

Process binding is a running container with the expected command plus responding
API, not PID memory attestation. NGAP association is not UE registration,
zero-PDU core census or successful traffic. The AMF/SMF/UE commissioning proofs
remain mandatory. No-authority shared-RAN legacy fallback has been removed.

## Validation limits and follow-ups

The original offline evidence is recorded in `.tmp/t01-implementation/native-pair-admission.md`.
Prior metre-compiler fixes still require independent acceptance; an interrupted
independent run is not converted into success by this batch.

Live 20-UE adoption/registration, actual zero-PDU census, application traffic,
runtime MongoDB apt/tini removal, byte-precision capacity support, dynamic NF
actuation and session-preserving HA are not completed by this offline batch.
