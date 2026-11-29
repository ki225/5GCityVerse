# Direct session control

The Dockerfile builds the pinned free5GC SMF at revision `2232d2992f204207e58830ac8ee55bf0cd832f92`. Rebuild and import the SMF archive whenever the managed sources or patches change.

## Session routing

With one configured UPF, NAS activation uses the SMF's ordinary routing. For multiple UPFs the backend posts `supi`, `pduSessionId` and `target` to `/nsmf-oam/v1/session-selection` before activation. The SMF resolves the name or UUID against its configured UPFs. The next allocation for that subscriber and PDU uses the selected candidate if it can serve the requested slice and DNN. The selection expires after a minute and is lost on SMF restart. An active session can be queried at the same endpoint by omitting `target`.

## Session QoS

Commissioning creates `$STATE/managed-qos` for SMF UID 65532. The Pod mounts that directory. The backend connects to `CITYVERSE_MANAGED_QOS_SOCKET` and sends a direct QoS command identifying the SUPI, PDU session and requested UL/DL rates. The response includes the native readback. Subsequent receiver intervals record the measured effect for the scenario.

See the [installation instructions](../../../../README.md) for the SMF build and deployment.
