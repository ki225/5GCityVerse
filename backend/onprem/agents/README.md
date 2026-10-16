# On-prem AI Agents

這個目錄以 **LangGraph 管理 Planner、Executor、Validator 三個 LLM Agent**。各角色只取得自己的 knowledge、階段 tools 和必要資料；政策寫入與驗證結論仍由原生證據檢查程式決定。情境持續期間重複觀測、決策、執行與驗證，把已驗證結果記入 memory。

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
| `graph.py`／`state.py` | StateGraph、條件路徑與只存 references 的流程狀態。 |
| `roles.py`／`knowledge/` | 三個角色的 Responses API tool calling、各自知識與 role × phase 權限檢查。 |
| `observations.py` | Planner 的 22 項只讀觀測：K8s、NF、slice、UPF、RAN、N6、流量與趨勢。缺少來源明示未配置／不可用。 |
| `persistence.py` | 私有原始證據、穩定 operation intent、每階段 metadata；與 LangGraph SQLite checkpoint 分開。 |
| `planner.py` | 舊 Planner 相容介面；正式 runtime 的三個模型角色由 `roles.py` 執行。 |
| `validator.py` | 檢查觀測及候選方案，獨立讀回原生 QER，並比較實驗組與保留組的效果。 |
| `executor.py` | 唯一可透過 QER adapter 寫入或還原政策的 Agent。 |
| `native_observation.py` | 將 round ledger 的 UE 擁有權、原生 receiver 視窗與實際 offered load 對齊；產生可驗證的每 UE 與網路彙總觀測。 |
| `native_runtime.py` | 在 coordinator 的 1–100 個流量 UE AI 分支持續取樣、執行 Agent 迴圈，並使用 `OnpremGroupQerProvider` 的原生 UPF readback 與可還原 QER journal。 |
| `startup.py` | 驗證 live runtime image 與 QER 設定；支援既有容量驗證或明示容量未驗證的 AI trial。 |
| `memory.py` | 保存已驗證的彙總結果；可檢索需求、profile 和評估目標相同的其他 round，不保存 UE 身分。 |
| `loop.py` | 舊迴圈相容介面與歷史 regression；`NativeAdaptiveRuntime` 已改用 LangGraph。 |

目前調整既有 slice 內的 **QER/QoS 政策**。新 graph 已接入 coordinator 的 AI 路徑，WSL 依賴已安裝並重載 backend。2026-10-16 的 100 UE 實跑全部連線，但仍在 AI 前失敗。後續 gen76／gen78 已越過身分查詢，定位到接收端 CPU 限流與 start 命令逾時；同 Pod 啟動排程提案待確認。已清理回到 gen79／0 UE，live E2E 未通過。詳見 [live 驗收](../../../test/RESULTS-2026-10-16-langgraph-live-e2e.md)與 [WSL 排查報告](../../../test/RESULTS-2026-10-16-wsl-diagnosis.md)。歷史模型呼叫與 QER 紀錄屬於舊迴圈，不能作為新 graph 的 live 證明。

最新請求支援單一／混合 slice、背景流量與 1–100 人，僅處理本輪選定的 UE。單 UE 沒有保留組時，驗證結果記為 `no_holdout` 並還原政策，不宣稱已取得對照效果。API 與 regression 詳見 [`scenario-api-spec.md`](../../../docs/onprem/scenario-api-spec.md)；新 graph 的完整 live 閉環尚未驗收通過。

測試：`python -m pytest test/test_langgraph_agents.py test/test_planner_observation_tools.py -q`

完整 regression：`python test/ai100_regression.py --output .tmp/your-new-regression-directory`

模型可分別設定 `CITYVERSE_PLANNER_MODEL`、`CITYVERSE_EXECUTOR_MODEL`、`CITYVERSE_VALIDATOR_MODEL`，未指定時沿用 startup 的 OpenAI client model。模擬時間、迴圈與 tool 上限可配置，正式 runtime 不再以固定四個結果視窗代表情境結束。詳細設定、恢復行為及尚未實作項目見 [實作說明](../../../docs/onprem/langgraph-agent-implementation.md)。
