# Native scenario validation

用於驗收 AI 在正常流量維持政策，以及受控限速時調整 QER 的能力。這些程式仍由 coordinator／Agent runtime 使用，因此保留為現用模組。

| 檔案 | 職責 |
| --- | --- |
| `normal.py` | 正常情境的 arm、ownership claim 與完成收據。 |
| `constrained.py` | 限速情境的註冊、claim、安裝 intent、quarantine 與狀態。 |
| `controller.py` | 協調 fixture 安裝／還原，委派原生 QER adapter。 |
| `native.py` | 原始／安裝後／內層還原／完整還原的原生 snapshot 與身分驗證。 |
| `restore.py` | 綁定原始值，保存 restore intent，驗證並釋放已還原的 fixture。 |

此處保存驗收流程，不預先填入本輪流量人數。人數與 slice 組合仍由 API 請求決定。既有設定 schema、journal 欄位及還原順序保留。

CLI 改為 `python -m backend.onprem.validation.normal ...`／`backend.onprem.validation.constrained ...`；`test/ai100_live_e2e.py` 已同步使用新路徑。搬檔與 API regression 不代表 live QER 效果驗收通過。

正常情境完成後，runner 使用 `normal release-normal` 對照實際 ledger 結案準備紀錄。已建立 claim 時仍要求原生 cohort 身分相符。若註冊失敗或在建立 claim 前取消，則核對原請求、allocation 所有權、已驗證的 round 清理、流量視窗清理及無政策寫入，保存獨立的 `retirement` 紀錄並保留 `claim=null`；不要求失敗的 UE 先建立 PDU，也不產生 AI／QER 效果證明。

Coordinator 在 1～100 UE 都會於量測前建立正常／限速情境的 claim。API regression 包含 3 UE、50 UE，以及部分註冊後取消並提交下一筆請求。

明確收到 admission 503、沒有建立 round 時，runner 使用 `normal withdraw-normal`；此操作要求原生零 UE 證據，並確認所有 durable round 都沒有該 requestId。只結案未使用的準備紀錄，不修改網路或把拒絕改成通過。
