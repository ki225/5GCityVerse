# On-prem AI Agents

這個目錄實作模擬情境中的 AI 政策閉環。每一輪讀取 UE 流量與網路觀測，讓 Planner 從當輪可執行的候選政策中選擇，再由 Validator 驗證、Executor 執行，最後把經驗證的結果寫入記憶，供下一輪參考。

```text
觀測與候選政策 → Planner → Validator（提案） → Executor（QER）
                                      ↓                  ↓
                              Memory ← Validator（QER 讀回與效果）
                                      ↓
                                    下一輪
```

| 檔案 | 職責 |
| --- | --- |
| `contracts.py` | 定義情境範圍、UE 數量、評估指標、QER profile 與變更上限。 |
| `planner.py` | 只讀彙總資料和候選方案 ID，呼叫模型選擇方案或不調整；不接收 SUPI。 |
| `validator.py` | 檢查觀測及候選方案，獨立讀回原生 QER，並比較實驗組與保留組的效果。 |
| `executor.py` | 唯一可透過 QER adapter 寫入或還原政策的 Agent。 |
| `native_observation.py` | 將 round ledger 的 UE 擁有權、原生 receiver 視窗與實際 offered load 對齊；產生可驗證的每 UE 與網路彙總觀測。 |
| `native_runtime.py` | 在 coordinator 的 1–100 個流量 UE AI 分支持續取樣、執行 Agent 迴圈，並使用 `OnpremGroupQerProvider` 的原生 UPF readback 與可還原 QER journal。 |
| `startup.py` | 驗證 live runtime image 與 QER 設定；支援既有容量驗證或明示容量未驗證的 AI trial。 |
| `memory.py` | 以 SQLite 保存已驗證的決策結果與改善幅度，不保存 UE 身分。 |
| `loop.py` | 協調重複觀測、決策、執行、驗證及還原；情境結束時停止。 |

目前調整既有 slice 內的 **QER/QoS 政策**。server／coordinator 已接入這個迴圈；歷史 100 UE live 實驗有模型呼叫與 QER 安裝／還原紀錄，完整 live E2E 尚未通過。

最新請求支援單一／混合 slice、背景流量與 1–100 人，僅處理本輪選定的 UE。單 UE 沒有保留組時，驗證結果記為 `no_holdout` 並還原政策，不宣稱已取得對照效果。API 與 regression 詳見 [`scenario-api-spec.md`](../../../docs/onprem/scenario-api-spec.md)；本次修改的驗證為離線測試，尚未重跑 live E2E。

測試：`python -m pytest backend/onprem/tests/test_onprem_adaptive_agents.py -q`
