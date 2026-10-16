# AI Agent 的 LangGraph 設計

日期：2026-10-15；2026-10-16 更新。**本文件保留核准設計，包含尚未實作項目；已落地範圍與差異以 [實作說明](langgraph-agent-implementation.md) 為準。**

使用者已確認採用：**Planner、Executor、Validator 三個 Agent 都使用 LLM，依角色與階段限制可呼叫的 tools；實際網路寫入與驗證結論由程式檢查。** 下文保留當時的設計；現況、已驗收範圍與尚未實作項目請查實作說明。

## 1. 目標與現況

改造前的 `AdaptiveAgentLoop` 以 Python 迴圈安排觀測、Planner、Validator、Executor、效果比較與 memory；只有 Planner 呼叫模型。`NativeAdaptiveRuntime` 當時已接上 coordinator、真實量測及 QER adapter；目前已切換成三個 LLM 角色的 LangGraph。

改為 LangGraph 管理三個 Agent 的工作流程、狀態與恢復。各角色只取得職責所需的 knowledge、資料及 tools；Planner 提案、Executor 操作、Validator 驗證，使用同一個 Validator 角色處理執行前與執行後兩個階段。

維持已定義的單一／混合 slice、1–100 個流量 UE、選定 UE 子集語意。當前可操作能力是既有 slice 內的 QER/QoS 調整；能力目錄須如實反映已接通的 adapter。

LangGraph 的 `StateGraph` 可安排固定與條件路徑，各 Agent 節點內再讓模型選擇可用 tools。[官方 workflow／agent 說明](https://docs.langchain.com/oss/python/langgraph/workflows-agents)

## 2. 方案比較

| 方案 | 模型角色 | 特性 |
| --- | --- | --- |
| A：三個 Agent 各自有 tools（使用者已選定） | Planner、Executor、Validator | 角色能自行選擇需要的資訊與工具；每輪模型呼叫與耗時增加，需逐階段記錄 |
| B：Planner 使用模型，其餘為程式節點 | Planner | 接近現況、遷移較少；Executor／Validator 依程式流程操作 |
| C：單一 Agent 取得全部 tools | 單一模型 | 職責與資料難以分開，無法清楚限制每個階段的操作範圍 |

採用 A，並讓程式驗證工具參數、證據與流程轉移；三個模型的設定可分別配置。

## 3. 架構

```mermaid
flowchart TD
    C[Coordinator：本輪需求與模擬時間] --> O[Observe：取得本輪選定 UE 的基準視窗]
    O --> P[Planner Agent：分析與提案]
    P --> V1[Validator Agent：執行前檢查]
    V1 -->|需修正| P
    V1 -->|可執行| E[Executor Agent：執行該提案]
    V1 -->|維持現況| V2[Validator Agent：執行後驗證]
    E --> V2
    V2 -->|退化、無效果或需還原| R[Executor：還原階段]
    R --> VR[Validator：確認原生還原]
    VR --> M[Memory：記錄結果與證據]
    V2 -->|有效或維持現況| M
    M --> W{模擬仍進行中？}
    W -->|是：等待下一個觀測時間| O
    W -->|否| CL[Cleanup：確認流量停止與政策還原]
    CL --> END[結束]
    E -->|操作結果不明| REC[Reconcile：核對 journal 與原生網路]
    REC -->|已釐清且可繼續| V2
    REC -->|需還原| R
    REC -->|無法釐清| CL
```

Observe、Memory、Reconcile、Cleanup 是系統節點，不增加 Agent 數量。所有取消、例外、模型失敗及程序關閉都有 cleanup 路徑；最終清理由 coordinator 的保護流程保證執行，不能依賴模型是否選擇還原 tool。

每個 Agent 內部有自己的 `model → tools → model` 小迴圈；外層 graph 決定何時交棒。節點數可以超過三個，Agent 角色仍為三個。

## 4. 每個階段可呼叫的 tools

下表的名稱為擬議介面，尚未建立實際 tool 函式。

| 角色／階段 | 可呼叫的 tools | 交付物 |
| --- | --- | --- |
| Planner／規劃 | 流量需求、K8s／NF／slice／RAN／UPF／N6／metrics／trend 查詢（詳見下節）、`list_policy_capabilities`、`search_lessons`、`get_previous_decision`、`propose_policy` | 具環境與網路觀測依據的提案，或維持現況及原因 |
| Validator／執行前 | `inspect_plan`、`check_round_scope`、`check_observation_freshness`、`check_policy_capability`、`read_native_qer`、`validate_plan` | 程式產生的 `validated_plan_ref`，或具原因的退回結果 |
| Executor／套用 | `get_validated_plan`、`get_action_status`、`apply_validated_plan` | 操作紀錄與執行結果 reference |
| Validator／執行後 | `read_native_qer`、`verify_installation`、`measure_result_window`、`compare_traffic_windows`、`verify_effect` | 安裝與效果的分開結論；需要保留、還原或補觀測 |
| Executor／還原 | `get_action_status`、`restore_owned_policy` | 還原操作紀錄 |
| Validator／還原確認 | `read_native_qer`、`verify_restoration` | 原生還原的驗證結果 |

### Planner 的環境與 5GC 觀測

Planner 採「全貌摘要 → 異常定位 → 必要細節」方式查詢。除了流量與 QER，應有 K8s 健康／資源／事件、NF inventory／健康／peer／錯誤、slice 拓撲／QoS、UE session、RAN、UPF／N6、流量與歷史趨勢 tools。各資料需標示來源、時間、範圍與缺口。

完整 22 項觀測 tool 目錄、資料欄位、既有 readers 與待補 adapter、查詢限制及驗收，見 [Planner 觀測工具設計](planner-observation-tools-design.md)。這些工具提供更完整的規劃依據，實際操作仍依 Executor 當前支援的能力。

### Tool 行為

- `get_traffic_demand`：取得 UI／API 接受的本輪人數與 slice 組合，不修改需求。
- `get_network_snapshot`：取得本輪觀測入口與各領域 references，包含可用的 K8s／NF／slice／流量分項；保留各來源時間與一致性限制。過期時回報 stale，交由 graph 安排重新觀測。
- `list_policy_capabilities`：回傳 adapter 目前支援的動作、參數範圍、適用群組與量測能力。新增能力由 registry 配置。
- `propose_policy`：保存提案。Planner 可選擇調整或維持現況；提案不會直接改網路。
- `validate_plan`：呼叫現有範圍、能力與證據檢查；只有全部成立，程式才建立對應當輪／觀測／提案版本的 `validated_plan_ref`。
- `apply_validated_plan`：以該 reference 取得確定的提案；執行前再次核對當前身分與可用性。Executor 不能在套用時改人數、群組或參數。
- `measure_result_window`：透過既有 coordinator sampler 執行選定 UE 的真實流量量測。此 tool 有量測工作副作用，僅在量測階段開放，與只讀查詢分開。
- `verify_installation`／`verify_effect`：分別核對原生 QER 與前後流量；結果由檢查程式與證據產生，模型負責分析與解釋。
- `restore_owned_policy`：還原本 round 持有的操作，不處理其他 round 或未選定 UE。

`validated_plan_ref` 是後端自動建立的內部資料 reference；不新增人員審核、核准金鑰或外部簽核步驟。

### 兩層 tool 限制

1. **模型層**：每個階段只綁定該階段的 tools。
2. **執行層**：dispatcher 再檢查實際 role、phase、round 與 tool allowlist；越權的 tool call 在進入 adapter 前拒絕。

不提供任意 shell、任意 kubectl、通用 HTTP 請求或自行選擇角色／階段的 tool。角色與階段由 graph 注入。

只讀查詢可以安排並行；網路套用、還原及量測工作依本 round 序列化。寫入階段不使用預設並行執行多個 tool call 的行為；模型回傳多筆寫入時先拒絕該批，不先執行其中一筆。

`ToolNode` 可執行 tools；`ToolRuntime` 可注入 state 與 context，其 runtime 參數不會放進模型看得到的 tool schema。具體套件版本於實作時鎖定並驗證相容性。[官方 tools 說明](https://docs.langchain.com/oss/python/langchain/tools)

## 5. 各 Agent 的 knowledge 與可見資料

| 角色 | Knowledge | 模型可見資料 |
| --- | --- | --- |
| Planner | K8s／NF 依賴、控制面／使用者面、slice／流量需求語意、QoS 動作含義、規劃目標、證據與經驗判讀 | 本輪人數、群組代號、K8s／NF／slice／流量摘要及定向細節、能力、前次決策、相關 lessons |
| Executor | 操作工具用法、執行狀態、失敗與還原語意 | 已驗證提案摘要、action reference、執行進度 |
| Validator | 原生證據判讀、前後量測可比條件、效果與不確定性語意 | 提案、觀測摘要、具來源的檢查結果與 evidence references |

三個角色各自保存對話與精簡交接資料。模型輸入由該角色的 view builder 產生，不直接序列化整份 graph state。

真實 SUPI／PDU／Pod UID 對應留在後端證據與 adapter，模型使用群組代號及 references。API key、K8s client、SMF 憑證等由私有 runtime services 提供，不能進入模型 prompt、工具回應、checkpoint 或共用 memory。

## 6. Graph state 與資料權責

Graph 的 state 保存流程位置與 references：

```text
round_id / generation / cycle_id / phase
request_ref / cohort_ref / observation_ref / capability_version
plan_ref / validated_plan_ref / active_policy_ref
action_ref / validation_ref / lesson_ref
last_decision / stage_status / stop_reason / diagnostic_refs
```

- 模型輸出的提案與解釋視為待檢查資料。
- 執行、原生安裝、效果與還原的狀態欄位，只有對應程式工具能更新。
- 模型不能藉由回傳 `Command`、任意狀態字典或文字結論改變 graph 的下一階段。
- 提案與執行綁定 round、generation、cohort、觀測視窗、policy revision 及能力版本。失效後重新觀測／驗證，不能沿用舊提案直接寫入。
- 1–100 人是公開 API 限制；三個 Agent 讀取當輪配置。QoS profile、評估目標、模型名稱及可用動作由 runtime 配置，不在 prompt 寫死特定人數、分配或唯一模型。
- tools 的輸入／輸出仍保留明確型別及必要欄位，以便測試、追蹤與互通。

## 7. 迴圈與模擬時間

正常停止條件由 coordinator 的情境生命週期提供：模擬結束、使用者取消、執行環境無法繼續。每輪重新讀入本輪流量需求、網路狀況與前次決策。

- 情境仍進行時，量測 → 決策 → 操作／維持現況 → 驗證 → memory → 等待下一個觀測時間。
- 不以固定四個視窗表示情境已完成。
- tool timeout、單階段 tool 次數、模型 token／成本上限及 graph recursion limit 都由 runtime 設定；耗盡時回報具體原因，不能假稱模擬正常結束。
- 開始新政策前，檢查剩餘情境時間是否足以容納執行與結果量測；不足時維持現況。
- 已發出的操作必須完成核對或還原；情境截止與模型逾時不能略過 cleanup。
- 安裝成功但沒有調整後量測時，記為安裝已確認、效果未確認。單 UE 無對照組時記為 `no_holdout`，沿用現行還原語意。

LangGraph 本身不會縮短既有 SMF／QER 操作耗時。原先慢速寫入超過量測視窗的問題，仍須用執行耗時與情境排程分別驗收。

## 8. Checkpoint、journal 與 memory

三種資料各自有來源：

| 資料 | 用途 | 建議儲存 |
| --- | --- | --- |
| Graph checkpoint | 恢復至哪個角色、階段及 cycle | 地端獨立 SQLite checkpoint DB，thread 對應 round 與 generation |
| 現有 round／QER journal | 記錄要做、已嘗試、原生確認及還原的操作 | 沿用現有 ledger／adapter DB，作為外部操作事實來源 |
| Learning memory | 保存結果、相似情境的經驗與解釋 | 延用並擴充 `ValidatedMemory`，透過 memory service 封裝 |

LangGraph 區分 thread checkpoint 與跨 thread 的長期 store；本專案可先保留既有 memory DB，透過介面接入。[官方 persistence 說明](https://docs.langchain.com/oss/python/langgraph/persistence)

### 重啟與操作重複

每筆操作使用穩定識別：`round + generation + cycle + plan digest + operation`。

1. 先寫 intent，再呼叫 QER adapter。
2. 重啟後先核對 journal 與原生網路。
3. 已完成的同筆操作回傳既有結果；確認已還原的操作也不重做。
4. 結果不明時先 reconcile，不能因 checkpoint 重跑節點就再送一次政策。
5. 確認不能續行時執行 owned cleanup；無法證明還原則回報未解決狀態。

需要考慮節點重跑及副作用的冪等性，不能只靠 checkpoint 宣稱外部網路操作只執行一次。[官方 graph API 的重執行說明](https://docs.langchain.com/oss/python/langgraph/graph-api#re-execution-and-idempotency)

### 經驗記憶

- 同一 round 的 episode：觀測摘要、提案、前次決策、工具與驗證結果。
- 跨 round 的 lesson：依 slice／流量組合、負載、能力版本與評估指標檢索，補足現行僅查同 scenario 的限制。
- 保存 `effect_verified`、`no_effect`、`regressed`、`no_holdout`、`no_op` 及具事實依據的失敗／不確定紀錄，分開標示信心與證據狀態。
- Memory 系統節點依證據紀錄；Agent 可讀取相關經驗與提出摘要，不能自行把未驗證結果升級為成功。
- 此處學習是經驗累積及檢索，不包含模型權重訓練。

## 9. 與目前後端的接法

```text
NativeRoundCoordinator
  └─ NativeAdaptiveRuntime（保留作為後端介面）
       └─ LangGraph StateGraph
            ├─ 三個角色及各階段 tools
            ├─ 現有 native observation／receiver sampler
            ├─ 現有 validator 的原生證據檢查
            ├─ 現有 QER adapter／journal
            └─ Memory service
```

以 LangGraph 接手 `AdaptiveAgentLoop` 的排程。既有 evidence／QER 邏輯封裝成 tools 與 services，切換後每個 round 只由一個 runtime 驅動。公開 scenario API 維持現有請求形狀。

建議檔案位置，皆為尚未建立的設計：

```text
backend/onprem/agents/
  graph.py                    # graph 與條件路徑
  state.py                    # 流程 state、角色 view、結果型別
  context.py                  # 私有 services 與 role context
  roles/                      # planner / executor / validator 的模型節點
  knowledge/                  # 各角色職責與領域知識
  tools/                      # observations / planning / policies / validation / memory
  tool_registry.py            # role × phase 的可用 tools
  native_runtime.py           # coordinator 介面與 graph 執行
```

現有 `planner.py`、`executor.py`、`validator.py` 的可重用邏輯逐步抽到對應 service；遷移期間維持單一操作來源。依相依關係完成轉移後，再移除舊迴圈與相容包裝。

## 10. 可觀測性與儲存

- 每個階段記錄 round、cycle、role、phase、tool 名稱、model／response ID、起訖時間、結果分類及 evidence reference。
- 前端可透過既有狀態 API 的擴充摘要顯示「正在規劃／檢查／套用／量測／還原」，並區分模型分析、工具完成與原生證據確認。
- checkpoint 只保留流程需要的資料與 references；各角色對話以當輪內容與前次摘要為主，避免每輪累積整份 prompt／100 UE 原始觀測。
- 儲存保留時間、checkpoint 清理與單 round 資料量上限由 runtime 配置。尚未釐清的操作 journal 保留至可確認還原，不隨一般 checkpoint 清理而刪除。
- 第一階段使用本地紀錄，不要求 LangSmith 或其他外部 tracing 服務。

## 11. 驗收設計

1. **職責與 tools**：Planner 無法操作 QER；Validator 無法套用政策；Executor 無法改動提案。偽造 phase、tool 名稱或 validated reference 均在操作前拒絕。
2. **1–100 UE**：單一／混合、1／15／99／100、背景＋事件、既有 100 僅選 15。未選 UE 沒有本輪流量工作或政策改動。
3. **真正工具選擇**：三個角色可依需要呼叫各自 tools；資料不足時能取得相關觀測、能力或經驗，而非只回傳固定候選 ID。
4. **效果語意**：安裝與效果分開；缺原生量測保持未確認；單 UE 為 `no_holdout`；no-op 能正常繼續或結束。
5. **恢復與取消**：在 intent 後、外部寫入後、checkpoint 前、量測中與還原中中斷；恢復不重複操作、不越過未確認的原生狀態。
6. **時間與工具呼叫**：情境結束後停止新政策；保留 cleanup；多筆寫入拒絕整批，tool 上限回報真實停止原因。
7. **memory**：只有具證據狀態的紀錄可進入 lessons；能在相似的另一 round 查到經驗；不包含 SUPI 或憑證。
8. **回歸與 live**：先通過既有 API／QER／流量／cleanup regression，再驗證真實各 slice 與混合流量。Graph 接通或測試通過均不直接代表 QoS 效果成立。
9. **Planner 觀測**：依觀測工具設計驗證多層健康、共享 NF、資源不足、metrics 未配置、跨 epoch、部分失敗及查詢上限；Planner 查詢不隱含啟動流量或操作未選 UE。

2026-10-16 已建立三 LLM 角色、StateGraph、階段 tools、22 項觀測 handlers、SQLite checkpoint／operation journal、memory 檢索及進度顯示，並接入 runtime。設計中的自動退回 Planner、保存天數清理、完整 instrumentation 等仍待實作；新 graph 尚未 live 驗收。見 [實作說明](langgraph-agent-implementation.md)。
