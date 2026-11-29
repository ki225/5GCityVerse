# Retained pre-traffic scenario after complete network removal

> 歷史操作紀錄（P3 以前）。現行安裝、操作與清除方式見 [on-prem 執行文件](../backend/onprem/README.md)。


Use this operator step only when an existing fixed-population scenario failed
before traffic started and its UE allocation remains quarantined after complete
network teardown. An explicitly cancelled scenario is also accepted only when
its allocation was never installed, its failure occurred before traffic, no
measurement or policy change exists, and cleanup is blocked with the exact
quarantined owner. Cancellation and original errors remain in its history.
It does not handle active intents or partial resource removal.

1. Stop owned applications and controllers. Complete the documented network
   teardown, retaining its successful receipt and original Pod UID inventory.
   Keep the original four databases and the stopped controller ownership record.
   The receipt must record successful stop, namespace/sandbox deletion and host
   cleanup, the original namespace UID, final namespace absence and DB backup
   paths. Do not construct a successful receipt for an incomplete teardown.

2. Set paths and identities from those retained operator records, then validate:

   ```bash
   sudo "$HOME/.venvs/5gcityverse-onprem/bin/python" -m backend.onprem.operations.recovery.reconcile_deleted_network \
     --ue-state "$UE_STATE" --round-state "$ROUND_STATE" \
     --population-state "$POPULATION_STATE" --intent-state "$INTENT_STATE" \
     --runtime-directory "$RUNTIME_DIR" \
     --application-record "$APPLICATION_RECORD" --controller-record "$CONTROLLER_RECORD" \
     --teardown-receipt "$TEARDOWN_RECEIPT" --teardown-sha256 "$TEARDOWN_SHA256" \
     --pod-inventory "$POD_INVENTORY" --inventory-sha256 "$INVENTORY_SHA256" \
     --backup-directory "$NEW_PRIVATE_BACKUP_DIR" --receipt "$NEW_PRIVATE_RECEIPT" \
     --kubectl "$(command -v kubectl)" --crictl "$(command -v crictl)" \
     --kubeconfig /etc/kubernetes/admin.conf --context "$KUBE_CONTEXT" \
     --namespace free5gc-onprem --old-namespace-uid "$OLD_NAMESPACE_UID" \
     --round-id "$ROUND_ID" --owner "$REQUEST_ID" --generation "$GENERATION"
   ```

3. Repeat the same command with `--apply`, then follow normal network/backend
   startup. Backup and receipt destinations must be new absolute paths beneath a
   private operator directory. Evidence SHA-256 values come from `sha256sum`.

The command acquires the launcher's existing OS lock and checks live Kubernetes
Pod UIDs, CRI sandboxes and containers. A recreated namespace is allowed only
with a different UID and no UE resources. Active/uncertain intent ownership,
foreign leases, changed identities and incomplete evidence cause refusal.

All four existing stores must use `DELETE` journals on the same filesystem.
One attached SQLite transaction releases only the proven absent cohort, retains
all citizen identities and original failure history, and appends an **unobserved**
empty generation. The backend must independently obtain fresh core/RAN evidence;
this recovery never marks registration, PDU, traffic or native-zero as verified.
Exact replay returns the durable receipt rather than repeating cleanup.
