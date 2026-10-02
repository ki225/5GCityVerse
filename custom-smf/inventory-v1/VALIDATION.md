# SMF authoritative inventory v2: build and live validation

## Result

The custom free5GC SMF fork at commit
`f91c2cd4b2c78139050797b451f5e3dfc3b9047f` was rebuilt and deployed to the
dedicated `cityverse-kubeadm-lab` on 2026-10-01 (Asia/Taipei). A real UERANSIM
UE completed registration, PDU Session establishment, and N6 traffic through
the custom SMF. The authenticated inventory reported the same session while it
was active and returned an authoritative empty snapshot after normal release.

## Immutable artifacts

- Local Docker image ID:
  `sha256:e2e673c99539ee57fa67ced18a5443c754adff98f2d67294d1373a4de028c7c3`.
- Imported OCI manifest digest:
  `sha256:4a74014220f2f53cc7cbd6c67e015440c3a111ae86c0a4a16fa973f91504c762`.
- Kubernetes image reference:
  `docker.io/cityverse/free5gc-smf@sha256:4a74014220f2f53cc7cbd6c67e015440c3a111ae86c0a4a16fa973f91504c762`.
- Retained ignored archive:
  `.cache/kubeadm-lab/free5gc-smf-f91c2cd-inventory-v2.tar`.
- Archive SHA-256:
  `fc700d4eb858897e1dffc5e8b362b0b4a3d173fbc43bac8c0530acec0e8b6b30`.
- Rendered runtime content SHA-256:
  `a044096b0896b7d78f1993f3072e9664a8bab9698460cf5edfbf79dfba7c1f32`.

The OCI archive was imported only into the `cv5g-cp` containerd store. No
public registry push is claimed.

## Build and deployment verification

- `Dockerfile.fork` checked out the exact fork commit, ran
  `go test ./internal/context ./internal/sbi/processor ./internal/sbi`, and
  built the binary with Go 1.25.5 for `linux/amd64`.
- Container execution as UID 65532 returned the expected SMF CLI help.
- `infrastructure/onprem-kubeadm/test_runtime.py`: 29 tests and 27 subtests
  passed.
- The renderer produced 95 resources and 21 deployments without modifying the
  default kubecontext.
- The SMF rollout reached revision 2 with one Ready pod and zero restarts.
- All four PFCP associations (`172.22.4.21` through `.24`) were accepted after
  rollout.
- The token is held in Secret `cityverse-smf-inventory`; it was never written
  to this report, the repository, a URL, or command output.

Rollback identity is the prior image
`free5gc/smf:v4.2.2@sha256:55043e366af867fda567156709c1dcf1ddad8827c2a246a64e0d4f6fea23718f`.
The pre-change inventory is retained under `.backup/`.

## OAM boundary verification

Against `GET /nsmf-oam/v1/sm-contexts`:

- missing bearer token: HTTP 401;
- incorrect bearer token: HTTP 401;
- Secret-backed bearer token: HTTP 200;
- response schema: `cityverse.smf-oam/v2`;
- `InventoryComplete`: `true`;
- `Consistency`: `atomic-membership-and-projection`;
- `BootEpoch`: `1a32bf9e-603b-4335-a3eb-5739e47528f9` for this SMF boot.

Before UE launch, the authenticated snapshot returned `Count: 0` and an empty
`Contexts` array.

## Live end-to-end evidence

The test UE was `imsi-208930100000001` on eMBB SST 1 / SD `000001`.

- UERANSIM reached `MM-REGISTERED/NORMAL-SERVICE`.
- PDU Session 1 reached `PS-ACTIVE` for DNN `internet`.
- `uesimtun0` held `10.101.0.1/16`.
- The SMF selected `upf-embb`; PFCP establishment and modification responses
  were accepted.
- UE-originated `ping -I uesimtun0 -c 3 -W 3 172.22.61.20` returned 3/3,
  0% loss, with 6.476 ms average RTT.
- AMF OAM and SMF inventory agreed on SM context
  `urn:uuid:80d8dd66-19e9-4d88-a279-a859de03b854`, SUPI, PDU Session ID, DNN,
  S-NSSAI, and UE address.
- During the active session the inventory returned `Count: 1` and
  `UpCnxState: ACTIVATED`.

The UE then performed normal NAS `deregister disable-5g`. UERANSIM reached
`MM-NULL`; SMF logged an accepted PFCP Session Deletion response and deletion
of the context from the pool. AMF OAM returned `null`, and the same SMF boot
returned authoritative `Count: 0`. The test pod was then deleted normally.

## NF identity reconciliation and post-rollout E2E (2026-10-01)

The runtime was rendered again from the pinned upstream chart: 95 resources,
21 deployments, SHA-256
`a044096b0896b7d78f1993f3072e9664a8bab9698460cf5edfbf79dfba7c1f32`.
The seven rendered stable NF instance IDs were applied as targeted Deployment
environment updates, preserving live-only SMF image-digest annotation and
unrelated resources. AMF, AUSF, UDM, UDR, SMF, NSSF, and PCF all completed
rollout at 1/1 Ready. The desired ID pattern is
`23e12894-5c6a-4fb4-8bd0-01000000000N`, with N=1 through 7 in that NF
order. The custom SMF image remained at its pinned OCI digest above.

The NRF reconciliation dry-run verified each new current ID and identified one
old profile per NF whose advertised endpoint matched the current service. AMF
OAM had no registered UE before deletion. Exactly those seven stale IDs were
deleted via NRF NFM DELETE (HTTP 204 each); no NRF database-wide reset occurred.
The strict `check-nf-registration` gate then passed with exactly one registered
profile and the expected stable ID for each of the seven NF types. The same
gate passed again after the UE test.

The AMF Recreate rollout closed the pre-existing SCTP associations. UERANSIM
gNBs did not reconnect automatically: an initial test UE timed out because
`gnb-embb` had no suitable AMF context. The four gNB Deployments were therefore
restarted and completed rollout at 1/1 Ready; each logged successful SCTP
connection and NG Setup Response. The unsuccessful test Pod was removed before
recreating the one-UE test Pod. The historical failed `cv-ue-g186-0` Pod was
left untouched.

The recreated `imsi-208930100000001` UE then reached
`MM-REGISTERED/NORMAL-SERVICE`; `nr-cli ps-list` showed Session 1 `PS-ACTIVE`,
DNN `internet`, SST 1 / SD `000001`, IP `10.101.0.1`. The custom SMF inventory
reported `InventoryComplete: true`, `Count: 1`, and an `ACTIVATED` context for
the same SUPI and session. UE-originated
`ping -I uesimtun0 -c 3 -W 3 172.22.61.20` succeeded 3/3 with 0% loss and
4.729 ms average RTT. Normal `deregister disable-5g` received De-registration
Accept and reached `MM-NULL`; SMF logged PFCP Session Deletion Accepted. On
the same SMF boot epoch (`62fc3164-2039-4b19-aead-b198278a3ca0`), inventory
returned authoritative `Count: 0`, and AMF OAM returned `null`. The test Pod
was then deleted. All seven NF and four gNB Deployments were 1/1 Ready in the
final check.
