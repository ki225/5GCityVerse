# Local operational command port

> 歷史操作紀錄（P3 以前）。現行安裝、操作與清除方式見 [on-prem 執行文件](../backend/onprem/README.md)。


The optional Linux Unix socket reuses the live `IntentService`, capacity checks,
native adapters and durable operation ownership. It has no approval file, login
token, peer-UID authentication or manually maintained hash allowlist.

Configure `operator_local` in the intent configuration:

```json
{
  "operator_local": {
    "socket_path": "/var/lib/cityverse/operator-native/commands/operator.sock",
    "command_directory": "/var/lib/cityverse/operator-native/commands",
    "owner_id": "EXISTING_SCENARIO_OWNER",
    "target_ids": ["EXISTING_TARGET"]
  }
}
```

Create the directory as the backend process user. Normal filesystem permissions
still apply; startup rejects an occupied socket and shutdown removes only its
own socket inode. Commands are serialized and cancellation drains accepted work.

Submit a JSON command directly, not an approval filename:

```bash
python3 -m backend.onprem.operations.calibration.operator_local \
  --socket /var/lib/cityverse/operator-native/commands/operator.sock \
  --command '{"schema":"cityverse.operator-command/v1","operation":"capture_calibration","owner_id":"EXISTING_SCENARIO_OWNER","payload":{}}' \
  --output /var/lib/cityverse/operator-native/commands/new-result.json
```

The example payload must be filled with the exact operation fields below;
empty or foreign scopes are rejected. The result is created exclusively.

- `capture_calibration`: `intent_id`, `intent_revision`, `scenario_binding`,
  `target_id`, and UUID `capture_id`. Reads existing native traffic and preserves
  measured evidence; does not start traffic.
- `publish_calibration`: `intent_id`, `intent_revision`, `scenario_binding`,
  returned `profile`, and `expected_registry_revision`. Requires current native
  evidence and the same active scenario; publication uses compare-and-swap.
- `capture_nf_capacity`: the existing NF measurement campaign payload, checked
  by the NF calibration service. It must retain target ownership and capacity.

The active backend dispatches these commands through its [local operator port](../backend/onprem/intents/interfaces/operator.py).
