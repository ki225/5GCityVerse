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
| `tool_execution.py` | 已驗證的前置唯讀工具批次，以 LangGraph 分支並行執行並等待全部結束。 |
| `observations.py` | Planner 的 22 項只讀觀測：K8s、NF、slice、UPF、RAN、N6、流量與趨勢。缺少來源明示未配置／不可用。 |
| `persistence.py` | 私有原始證據、穩定 operation intent、每階段 metadata；與 LangGraph SQLite checkpoint 分開。 |
| `validator.py` | 檢查觀測及候選方案，獨立讀回原生 QER，並比較實驗組與保留組的效果。 |
| `executor.py` | 唯一可透過 QER adapter 寫入或還原政策的 Agent。 |
| `native_observation.py` | 將 round ledger 的 UE 擁有權、原生 receiver 視窗與實際 offered load 對齊；產生可驗證的每 UE 與網路彙總觀測。 |
| `native_runtime.py` | 在 coordinator 的 1–100 個流量 UE AI 分支持續取樣、執行 Agent 迴圈，並使用 `OnpremGroupQerProvider` 的原生 UPF readback 與可還原 QER journal。 |
| `startup.py` | 驗證 live runtime image 與 QER 設定；支援既有容量驗證或明示容量未驗證的 AI trial。 |
| `memory.py` | 保存已驗證的彙總結果；可檢索需求、profile 和評估目標相同的其他 round，不保存 UE 身分。 |

目前調整既有 slice 內的 **QER/QoS 政策**。新 graph 已接入 coordinator 的 AI 路徑。2026-10-19 已完成一次 50 UE 明示限速 fixture 的真實三 Agent、QER 效果與清理閉環，見 [驗收紀錄](../../../test/RESULTS-2026-10-19-live-ai50-browser.md)。這不代表一般負載或 100 UE 容量已驗證。2026-10-18 已完成 Pod 常駐 traffic manager 的 idle 控制通道與小型真實流量 smoke；不能將這些結果當作 50／100 UE AI E2E 通過證明。詳見 [traffic manager 驗證](../../../test/RESULTS-2026-10-18-traffic-manager.md)。

最新請求支援單一／混合 slice、背景流量與 1–100 人，僅處理本輪選定的 UE。單 UE 沒有保留組時，驗證結果記為 `no_holdout` 並還原政策，不宣稱已取得對照效果。API 與 regression 詳見 [`scenario-api-spec.md`](../../../docs/onprem/scenario-api-spec.md)；QoS 不縮減負載模式本次僅做離線驗證，尚無新的 live 容量證據。

日常 API regression：`python test/api_regression.py --output .tmp/your-new-regression-directory`。

舊 `planner.py`、`loop.py` 已移至 `archive/legacy/agents/`；正式 startup 直接組裝三個 `ResponsesToolModel`，不再建立舊 Planner。現用 subsystem 測試在 `test/subsystems/onprem/`，需要調查相關功能時才個別執行。

模型可分別設定 `CITYVERSE_PLANNER_MODEL`、`CITYVERSE_EXECUTOR_MODEL`、`CITYVERSE_VALIDATOR_MODEL`，未指定時沿用 startup 的 OpenAI client model。`CITYVERSE_AI_MAX_CYCLES` 預設 5、接受 1–5；不再使用整體模擬持續秒數。每輪 Planner 初始輸入含結構化 `resources.cpu`、`resources.memory`、workloads requests／limits、來源時間與缺值，未知值為 null。詳細設定、恢復行為及尚未實作項目見 [實作說明](../../../docs/onprem/langgraph-agent-implementation.md)。

正式 runtime 完成評估後保留已驗證的政策，由 coordinator 持續執行原生流量視窗；取消、錯誤或排隊情境接手時，仍使用原有 QER 還原與原生釋放證據。評估完成、情境運作與資源釋放分開呈現。五輪持續行為已做 API regression；gen212 的 live 完成 2/5 輪，第三輪後置驗證失敗，完整五輪及評估後持續運作尚未 live 通過，見 [耗時驗收紀錄](../../../test/RESULTS-2026-10-19-timed-ai50.md)。

## Validator 前置工具並行

前置階段開啟模型的 `parallel_tool_calls`，由模型一次選擇所需的獨立讀取。`inspect_plan`、`check_round_scope`、`check_observation_freshness`、`check_policy_capability`、`read_native_qer` 明確標為 `parallel_safe`；同一批皆可並行時，透過 LangGraph `Send` 分支執行，預設最多四個同時處理。

整批工具先通過名稱、參數、call ID、權限與預算檢查才執行。各分支使用同一個封存的 before reference，各自核對即時擁有權；回傳結果維持模型原始呼叫順序。任一工具失敗仍等待其餘分支結束，再使本階段失敗，期間不啟動下一次模型判斷或 Executor。

`validate_plan` 是獨立的 terminal，必須等讀取結果收齊後才能呼叫，仍重新檢查目前身分及原生 QER。寫入／terminal 不接受與其他工具混在同一批；其他階段保持原有執行方式。freshness 工具一次取回 rows／seal，不再重複同一個讀取。

工具 handler 並行，audit／證據／畫面 target callbacks 以鎖序列化，保留每個 call 的開始、結束與 duration。前置常見流程可用一次批次讀取加一次 terminal 模型回應完成，模型仍可依結果補查，不硬性規定兩次。

並行子圖不另存 checkpoint，恢復由外層 graph 負責；前置唯讀批次可能重新執行。執行版本已升為 6，舊版本 checkpoint 不套用新執行契約。對應 HTTP regression：`test/api/test_parallel_precheck_api.py`。這次修改尚未進行新 live E2E，不能宣稱實際 LLM 已減為兩次或已解決第三輪量測後處理延遲。

流量請求可選 `trafficMode`：預設功能測試依預算分配；QoS 實驗保留原始情境負載並受操作端產生器上限限制。Planner 取得模式與 requested／applied 彙總。回合 `sla` 摘要沿用可信任的凍結目標，獨立於政策相對效果與流程結果；詳見 [流量模式](../../../docs/onprem/traffic-modes.md)。
