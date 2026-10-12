# On-prem AI Agents

這個目錄實作模擬情境中的 AI 政策閉環。每一輪讀取 UE 流量與網路觀測，讓 Planner 從已核准的候選政策中選擇，再由 Validator 驗證、Executor 執行，最後把經驗證的結果寫入記憶，供下一輪參考。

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
| `memory.py` | 以 SQLite 保存已驗證的決策結果與改善幅度，不保存 UE 身分。 |
| `loop.py` | 協調重複觀測、決策、執行、驗證及還原；情境結束時停止。 |

目前調整的是既有 slice 內的 **QER/QoS 政策**，不是替 UE 動態選擇 slice。這套模組已有測試，但尚未接入 server 的 live 100 UE 流程；不能將模組測試視為 live E2E 驗收。

測試：`python -m pytest backend/onprem/tests/test_onprem_adaptive_agents.py -q`
