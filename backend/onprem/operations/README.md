# Operations

明確執行的維運工具與現行恢復 adapter。匯入模組不代表已執行命令；有副作用的工作仍需由其 CLI／上層協調者啟動。

| 目錄 | 內容 |
| --- | --- |
| `provisioning/` | Subscriber 建置，保留 WebConsole 認證與 runtime SQN 保護。 |
| `diagnostics/` | 網路遙測計畫／bundle、原生 session readback、owned-resource cleanup 證據。 |
| `validation/` | Functional traffic producer／acceptance、network lifecycle 收據；委派現用 collector 與 traffic adapter。 |
| `recovery/` | `retired_epoch.py`、`retired_epoch_worker.py`；現行 batch 使用的通用舊 process epoch 清理協定。 |

命令以專案根目錄為工作目錄：

```sh
python -m backend.onprem.operations.diagnostics.network_telemetry_cli --help
python -m backend.onprem.operations.diagnostics.native_session_readback --help
python -m backend.onprem.operations.validation.functional_traffic_acceptance --help
python -m backend.onprem.operations.provisioning.subscribers --help
```

特定 gen／missing-pod／WSL 事故工具已搬到 `archive/legacy/operations/recovery/`，不屬於日常 backend 的啟動流程。既有明示 startup recovery intent 仍會延遲載入對應 legacy adapter，不會因搬檔而被忽略。
