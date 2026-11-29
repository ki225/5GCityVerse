# Measure a single-session AI QoS adjustment

This optional host test starts the eMBB workload at its normal rate, measures
the capacity of that PDU, then lets the operator set an initial uplink rate.
The AI makes its decision after these steps. Keep the original receiver
measurement, the operator's installation receipt, the AI decision and the
post-decision receiver measurement as separate evidence.

After commissioning and before starting the backend, run the following under
the same Linux account that runs it. Use the private installation state from the
main README.

```bash
sudo install -d -m 0700 "$STATE/journals/qer-campaign"
```

Start the system normally. In the browser select one resident (`ue-001`),
eMBB, the commissioned UDP uplink profile, basic quality and observe-only
continuity. Submit the scenario and wait for its active receiver report. Use
the active round ID shown beside **輪次** for `ROUND`. The local on-prem UI
assigns the principal `local-operator`.
The shared UPF target in the four-gNB example is `upf-shared`.
Run this single-session experiment on the first active PDU of a freshly
commissioned city. Switching to a different UE can retain the earlier UE's
PDU. Calibration checks the shared UPF's entire session list and requires
it to match the measured workload. To use a different resident on a fresh
city, select that resident in the browser and use the same UE ID in `scope`.

```bash
ROUND=$(curl -fsS 'http://127.0.0.1:8000/api/scenarios/current?view=summary' |
  "$CITYVERSE_PYTHON" -c 'import json,sys; s=json.load(sys.stdin); assert s.get("roundId") and s["stage"]!="completed"; print(s["roundId"])')
campaign=(sudo "$CITYVERSE_PYTHON" -m backend.onprem.operations.deployment.qer_campaign)
scope=(--state-dir "$STATE" --round-id "$ROUND" --owner local-operator
       --ue-id ue-001 --target-id upf-shared --ul-kbps 350)
"${campaign[@]}" calibrate "${scope[@]}" --valid-for-seconds 3600
"${campaign[@]}" install "${scope[@]}"
```

`calibrate` samples the full-rate workload and publishes its verified native
path evidence. The example requests a one-hour validity window for the
20-UE host. The default is 900 seconds. Each subsequent decision checks the
current session cohort, SMF/UPF incarnation, hardware, sender and route.
After expiry, a new full-rate capture is required.
`install` performs one fresh city observation and binds the
operator's claim to the exact scenario generation, PDU, native QER version
and calibration digest. It journals the plan before sending the change.
Repeat the same command after an interruption to reconcile its native receipt.
To inspect the plan before authorizing a write, use `plan`, then `apply`;
the separate apply performs another fresh observation. Both modes preserve
the downlink and subscription authorization. It uses the commissioned writer
lock, SMF compare-and-swap and native UPF readback. Its `installed` result
describes the operator action. Compare the next complete receiver window
against the 350 kbps configured limit before pressing **執行本輪 AI 決策**.

If the calibration expires while this campaign is still the only QER owner,
and AI has issued no decision or binding, keep the original scenario running.
Use this explicit command to measure its full-rate path again.

```bash
"${campaign[@]}" remeasure "${scope[@]}" --valid-for-seconds 3600
"${campaign[@]}" status "${scope[@]}"
```

The operator temporarily restores the original subscribed rate, measures the
same native UE/PDU, sender and receiver, then reinstalls the initial uplink
limit. The private campaign journal retains both versioned native receipts,
the original calibration and the new calibration digest. An interrupted
request can use the same command to reconcile its recorded operation.
AI can proceed after the campaign returns to `installed`. Check the receiver
rate again before requesting an AI decision.

If that newly measured profile also expires before the first AI decision,
use its exact digest to authorize another measurement. Repeating the command
with the same digest reconciles the same operation. Earlier measurement and
native installation receipts remain in the private journal.

```bash
PRIOR=$("${campaign[@]}" status "${scope[@]}" |
  "$CITYVERSE_PYTHON" -c 'import json,sys; print(json.load(sys.stdin)["result"]["calibrationDigest"])')
"${campaign[@]}" remeasure "${scope[@]}" --valid-for-seconds 3600 --prior-calibration-sha256 "$PRIOR"
```

Record the decision shown by the UI and its verified native outcome. An AI
adjustment requires a distinct AI operation and subsequent native QER
readback. Verify its service effect against the receiver's subsequent complete
five-second windows. A hold or denied decision is a valid result to report.

If the AI installed and committed a second policy for the session, retire the
operator claim while the scenario is active. This verifies that the remaining
claim explains the current native rate.

```bash
"${campaign[@]}" retire "${scope[@]}"
"${campaign[@]}" status "${scope[@]}"
```

Keep the backend and its private state available until retirement completes.
If the AI held or denied the change, end the scenario first. Before starting
another scenario, restore the original rate on its retained PDU:

```bash
"${campaign[@]}" restore "${scope[@]}"
"${campaign[@]}" status "${scope[@]}"
```

`restore` verifies the original scenario's completed cleanup, requires that
the campaign is the PDU's only remaining policy, and checks the effective
rate on the UPF after restoration. On `restored-awaiting-teardown` the UE is
available for reuse at its original rate. The native shared owner and its
restored claim remain recorded for this PDU. If the original PDU has already
ended, use `retire` instead. It verifies the completed scenario and two
matching native absence observations.

### Start a new measured scenario on the restored PDU

Keep the preceding round ID after its `restore` returns
`restored-awaiting-teardown`. In the browser submit a new scenario for the
same resident, slice and shared UPF. Wait for the new receiver's traffic at
the restored full rate. Before selecting the AI button, run the following
with the same Linux account, resident ID and state directory:

```bash
OLD_ROUND=$ROUND
ROUND=$(curl -fsS 'http://127.0.0.1:8000/api/scenarios/current?view=summary' |
  "$CITYVERSE_PYTHON" -c 'import json,sys; s=json.load(sys.stdin); assert s["stage"]=="running"; print(s["roundId"])')
test "$OLD_ROUND" != "$ROUND" || exit 1
scope=(--state-dir "$STATE" --round-id "$ROUND" --owner local-operator
       --ue-id ue-001 --target-id upf-shared --ul-kbps 350)
"${campaign[@]}" calibrate "${scope[@]}" --valid-for-seconds 3600
"${campaign[@]}" rollover "${scope[@]}" --from-round-id "$OLD_ROUND"
```

Use the same UE ID from the preceding experiment in both commands. The
predecessor must have created this PDU, completed cleanup, restored its
original QER and recorded zero AI operations. The operator command checks
the fresh calibration, distinct job and receiver, SMF and UE incarnations,
and sole restored claim before installing the new initial rate. It records
the new claim and the predecessor's transfer. If the reply is lost, repeat
the identical `rollover` command. Pending native installation is read back
under its original operation ID. Once `installed` is returned, check the
new receiver's rate and start AI from that scenario in the browser.

After a lost acknowledgement, rerun the same `install`, `apply` or `restore` command. A
pending dispatch is reconciled by native readback. A conflicting owner,
changed PDU or missing proof keeps the journal for diagnosis. Follow the main
README shutdown and run `decommission_city --apply` with the original state.
It checks the original cluster and node, confirms namespace deletion and
collects two container-runtime observations proving the city's processes
have stopped. Run the same `status` command offline to read
`archived-native-resources-removed` and its evidence. The private journals
then serve as the historical record of the installed and restored settings.
