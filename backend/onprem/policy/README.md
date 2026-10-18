# Policy

現用的政策 adapter 與安全檢查。AI 的推理與流程位於 `agents/`，流量量測位於 `traffic/`。

| 檔案 | 職責 |
| --- | --- |
| `group_qer.py` | `GroupQerAdapter`：綁定本輪 UE，記錄政策 intent，套用、讀回與還原 QER。 |
| `group_qer_provider.py` | `OnpremGroupQerProvider`：介接真實 SMF／UPF，提供 commissioned capability 與原生觀測。 |
| `identity.py` | Canonical JSON、fleet lease 身分驗證；供正式與歷史 adapter 共用。 |
| `errors.py` | 共用的 `PolicyBlocked`／`InvalidPolicyDecision`，避免匯入舊政策實作。 |
| `safety.py` | 檢查持久化 policy inventory 與 quarantine，拒絕把缺失／損毀紀錄當成安全。 |
| `absence.py` | 對已知原生 binding 唯讀查詢 PCF absence；歷史事故 proof 延遲交給 `archive/legacy/policy/pcf_history.py`。 |

舊 N5、oracle 與 commissioning 已移至 `archive/legacy/policy/`。正常／限速驗收情境位於 `validation/`；AF callback 持久化位於 `storage/callbacks.py`。

組裝由 `application/providers.py` 與 `agents/startup.py` 負責；Controller 不直接建立政策 adapter。此模組沒有獨立公開 HTTP API。
