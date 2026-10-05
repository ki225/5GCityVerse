# On-prem exact-SUPI SMF QER candidate

This build adds the authenticated `/nsmf-oam/v1/qer-actuation` route to the
on-prem inventory-v2 SMF while retaining its UDM SDM GET retry. It changes
PFCP QER update serialization and supplies targeted Go tests. The HTTP route
accepts only one exact SUPI selector; it rejects context, DNN and slice-wide
selectors. A token file is required at runtime. The existing authoritative
`VisitSMContextSnapshot` supplies candidate contexts, and the SUPI is checked
again while each context is locked before a PFCP update.

The source base is `ki225/smf` commit
`f91c2cd4b2c78139050797b451f5e3dfc3b9047f`. The copied retry patch is
identical to `infrastructure/onprem/kubeadm/patches/smf-udm-sdm-get-retry.patch`
(SHA-256 `b2de7f24962d79428376afbb83ad66f2f8c7736a2a491b02a55a6c22d32ab9b5`).
The QER patch was generated against that fork plus the retry patch; it is not
the cloud SMF patch applied unchanged.

Build from this directory with Docker running:

```sh
docker build --network=host -t cityverse/free5gc-smf:group-qer-v1 .
```

The Dockerfile pins both base image digests, checks the fork commit and patch
applicability, runs Go tests, and builds a static Linux binary. Before any
deployment, record an immutable OCI manifest digest, verify availability on
the on-prem core node, review the candidate against the currently deployed
inventory-v2 image, and obtain the separate commissioning acceptance required
by the backend. Do not enable `smfGroupQer` merely because the image builds.

Local integration evidence (2026-10-04): the exact pinned fork and both patches
built into a local Linux amd64 image. The Docker build ran the four targeted Go
packages successfully. The image ID is
`sha256:6d534e6fdcd0ff9f65920ef21bab3ddc7e57fe9395469f5ced024201ddc48a14`.
An ignored OCI archive at `.cache/group-qer-v1-build/smf-group-qer-v1.oci.tar`
has manifest digest
`sha256:132a7b550153c78570096ad44d39d61c9d766727b44c900559cdaeb29d2caeaa`
and was accepted by containerd in a separate verification namespace. In a
network-none SMF container with a test-only h2c NRF, OAM health and eight HTTP
authorization/selector checks matched expectations; see the ignored
`isolated-api.json` and `image-evidence.json` beside the archive. The image
has not been distributed or deployed, and no live SMF or Secret was changed.
