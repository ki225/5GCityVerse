# LangGraph 三 Agent 實作

日期：2026-10-16。程式實作與離線 regression 已完成；**00:51（Asia/Taipei）已在 WSL 安裝依賴並重載 backend，`/health` ready。尚未取得新 graph 的 live E2E 證據**。

## 執行路徑

`NativeRoundCoordinator → NativeAdaptiveRuntime → LangGraphAgentLoop`。

```mermaid
flowchart TD
    O[Observe：本輪原生接收端視窗] --> P[Planner LLM：查詢與提案]
    P --> V[Validator LLM：執行前檢查]
    V -->|套用| E[Executor LLM：套用已驗證方案]
    V -->|維持| A[Validator LLM：原生 QER 與流量效果]
    E --> A
    V -->|更換現行政策| R[Executor LLM：還原]
    A -->|無效果或退化| R
    R --> VR[Validator LLM：原生還原確認]
    VR --> M[Memory：保存程式驗證結果]
    A -->|有效或維持| M
    M --> O
    O -->|情境結束| C[程式 Cleanup]
    E -->|失敗| C
    P -->|失敗| C
    V -->|失敗| C
    A -->|失敗| C
    R -->|失敗| C
    VR -->|失敗| C
```

三個角色都會呼叫 LLM 選擇當階段工具。維持現況且沒有政策要還原時，不會為了湊角色數額外呼叫 Executor。沒有 Oracle 或人工核准金鑰。

## 角色與工具

| 角色／階段 | 可呼叫工具 |
| --- | --- |
| Planner／plan | 22 項觀測工具；`get_traffic_demand`、`get_network_snapshot`、`list_policy_capabilities`、`search_lessons`、`get_previous_decision`、`get_current_policy`、`propose_policy` |
| Validator／precheck | `inspect_plan`、`check_round_scope`、`check_observation_freshness`、`check_policy_capability`、`read_native_qer`、`validate_plan` |
| Executor／apply | `get_validated_plan`、`get_action_status`、`apply_validated_plan` |
| Validator／postcheck | `read_native_qer`、`verify_installation`、`measure_result_window`、`compare_traffic_windows`、`verify_effect` |
| Executor／restore | `get_action_status`、`restore_owned_policy` |
| Validator／restoration | `read_native_qer`、`verify_restoration` |

模型只收到本階段的工具定義，dispatcher 再檢查工具與封閉參數 schema。整批工具呼叫先驗證再執行；包含寫入或終結工具的多筆呼叫整批拒絕。角色、round、generation、SUPI 與原始證據不能由模型指定。Executor 只能套用程式產生的本輪 `validated_plan_ref`。

Planner 查詢本身不啟動 probe、UE 或流量；`measure_result_window` 有量測工作副作用，只開放在 Validator 的後測階段，透過 coordinator 原生 sampler 執行。

目前 Planner 可提案的動作仍為現有能力目錄中的群組／QER profile，或 hold。hold 保留現行政策並繼續觀測；選擇不同政策會先還原，再進入下一輪重新規劃。無 slice migration、NF 重啟或 K8s 擴縮 adapter。

## 觀測資料現況

22 個介面已具備 handler，實際資料依 reader 是否配置及底層 API 是否可用回報。

| 資料 | 已實作來源／限制 |
| --- | --- |
| K8s Node／Pod／event | 專案 KubeadmDriver；固定 context／namespace，已知 workload references；bounded query 與短快取 |
| CPU／記憶體 | `metrics.k8s.io` Pod/container 真實值、原始 timestamp、requests／limits；不部署 metrics-server，不把缺值變成 0 |
| NF inventory／health | 已部署 Pod 的 NF 角色、各 instance Ready、restart／OOM；NRF registration、應用健康未知 |
| NF log | 指定已知 NF instance、container、時間與筆數；只送錯誤分類次數，原文不送給模型 |
| slice／UE／流量 | 已提交 round 的 allocation、選定 UE、原生 receiver；round counts 明示不是每 slice 的獨立註冊計數 |
| QoS／UPF | 原生 QER reader；selected-session rates、QER 數量、UPF epoch；5QI／ARP／完整 FAR 與 PFCP heartbeat 未配置 |
| RAN／peer | 已提交的 RAN health 摘要；缺 SBI／PFCP 等資料明列缺口 |
| N6 | receiver workload Ready 與已量測流量；listener 獨立驗證未知 |
| trend | 同 round／generation／UPF epoch 的最多 256 筆觀測；樣本不足明示 partial |
| packet path／drop／throttling | 預設 `not_configured`；可注入可信任的結構化只讀 reader |

所有查詢有來源、時間、範圍與缺口。查詢快取不更新原始採集時間。共享 NF 的資源不能直接算到某個 slice。

## 持久化與恢復

- LangGraph checkpoint 使用 SQLite，state 保存 refs、cycle、階段與 bounded status，不保存 prompts、原始 SUPI 或 tool 對話。
- 同一私有目錄另存 evidence SQLite，可含精確 UE 身分以供程式驗證；不得公開。QER adapter journal 仍是網路操作的權威紀錄。
- 寫入前先保存穩定 operation intent。若原生寫入已成功但 graph 尚未保存 receipt，重試會核對同 Planner response／candidate 的 adapter journal 與原生 QER；不重送同一筆寫入。
- 只有可確認 installed、身分與 QER 一致的既有操作能接續。無對應 journal、結果不明、scope／設定變更或原生不一致時停止並走 cleanup。這不是不經查證自動重試所有失敗。
- 取消、模型／工具／資料錯誤、預算耗盡均走程式 cleanup；不依賴 LLM 是否選擇還原。完成 cleanup 後避免在同一次 run 的 finally 重複還原。coordinator 保留原有最終清理。
- 相同 outcome／memory replay 可重入，內容改變則拒絕。memory 檢索相同群組人數、profiles、指標與門檻的其他 round；僅保存彙總，不訓練模型權重。
- 關閉 ambient LangSmith tracing。metadata audit 每 round 最多保留 10,000 筆，不保存 prompts／原始 log。
- Responses API 使用 `store=false`，同階段多次呼叫會完整帶回 output items 與 function results，包括 encrypted reasoning context；遵循 [OpenAI 官方推理上下文說明](https://developers.openai.com/api/docs/guides/reasoning)，對話不寫入 graph checkpoint。

## 設定

安裝 `backend/onprem/requirements.txt` 中鎖定的 `langgraph==1.2.15` 與 `langgraph-checkpoint-sqlite==3.1.2`。Windows 測試環境與 WSL backend venv 均已安裝；運行中的 backend 使用工作區最新原始碼，三個角色目前均設定 `gpt-5.5`。

重載時的驗證為 Windows／WSL loopback API HTTP 200、23/23 Pod Ready、四個 RAN peers connected。2026-10-16 隨後已從 UI 實跑 100 UE：gen74 全部註冊、PDU、連通並進入基準量測，但 detached 身分查詢失敗，沒有新 graph／模型／QER 收據。最後重跑在 PCF 基準觀測被拒絕，未建立新 round。已完成清理，gen75 為 stopped／0 UE、23/23 Pod Ready。scenario API 保持未認證容量 AI trial：`verifiedMaxUes=0`、`admissionMaxUes=100`、`aiPolicy=true`。完整證據與未解問題見 [live 驗收報告](../../test/RESULTS-2026-10-16-langgraph-live-e2e.md)；原重載證據仍在 `.tmp/backend-reload-20261016/evidence.json`。

原生 QER reader 現在可使用啟動器配置的四個 loopback UPF relay，保留 epoch／SEID／PDR／QER 驗證。資源基準的五組獨立觀測改為並行；NativeCollector 的 RAN 與 UE TUN 探測也並行，未放寬既有 freshness。獨立 100 UE collector 實測由一次逾時的 12.377 秒降至 7.962 秒；完整 UI live 路徑尚未通過。

| 環境變數 | 預設 | 合法範圍 |
| --- | --- | --- |
| `CITYVERSE_PLANNER_MODEL` | startup client model | 有效模型名稱；API 實際可用性仍需 live 確認 |
| `CITYVERSE_EXECUTOR_MODEL` | 同上 | 同上 |
| `CITYVERSE_VALIDATOR_MODEL` | 同上 | 同上 |
| `CITYVERSE_AI_SCENARIO_SECONDS` | 180 | 30–86400 秒 |
| `CITYVERSE_AI_MAX_CYCLES` | 1000 | 1–10000 |
| `CITYVERSE_AI_MAX_TURNS` | 8 | 每角色階段 1–30 |
| `CITYVERSE_AI_MAX_TOOL_CALLS` | 24 | 每角色階段 1–100 |
| `CITYVERSE_AI_INTERVAL_SECONDS` | 1 | 0–60 秒 |
| `CITYVERSE_AI_MAX_POLICY_CHANGES` | 3 | 0–1000 |
| `CITYVERSE_AI_CHANGE_COOLDOWN_CYCLES` | 1 | 1–1000 |

正式 runtime 不再固定四個結果視窗；依模擬時間結束，另有防止失控的 cycle／tool 預算。最後政策寫入前再檢查剩餘時間。既有原生 evidence 時效與 cohort 檢查仍生效；增加情境時間不等於放寬舊基準資料時效。

狀態 API 新增 `agentRuntime` 摘要，前端顯示 AI 階段。它使用獨立 updatedAt；相同 sequence 的進度更新不修改原生量測、counts 或 observedAt，也不使 QER fence 失效。

## 尚未實作／尚未驗收

2026-10-16 後續排查：gen76／gen78 同樣 100 UE 全部連線，在 receiver start 階段逾時，
尚未進入三 Agent。原生證據確認 receiver 的 4 CPU 配額在啟動尖峰有 throttling。
已修正重複 socket 掃描及 PFCP 啟動證據讀取；同 Pod 排隊準備的行為變更仍為待確認提案。
最後為 gen79／0 UE，清理與 23/23 Pod Ready 已核對；詳見 [診斷報告](../../test/RESULTS-2026-10-16-wsl-diagnosis.md)。

- 新 graph 的真實 OpenAI／WSL／K8s／5GC live E2E 尚未通過；本次卡在 AI 前的基準量測／PCF 觀測，舊 round 證據不能代替。
- NRF／全 NF SBI instrumentation、Node metrics、CPU throttling、N6 listener 與 packet-path reader 的完整 live 配置。
- 觀測分頁、按保存天數自動清理已完成 round 的 checkpoints／evidence；目前以預算及 bounded history／cache／audit 控制單輪成長，不會自動刪除不明操作 journal。
- Validator 退回 Planner 的自動修正路徑、任意自由參數政策與其他網路 actuator。當前驗證失敗會停止並還原。
- 跨程序死亡後的完整 live round 恢復驗收。離線已測 graph 完成後 replay，以及真實 adapter journal 的寫入／checkpoint 間隙恢復；coordinator 的既有恢復與清理規則仍生效。
- 舊環境 QER 操作耗時超過量測／證據有效期的問題，不能以換 LangGraph 視為已解決。

測試入口：`test/test_langgraph_agents.py`、`test/test_planner_observation_tools.py`、`frontend/src/onprem/services/__tests__/agentProgress.test.ts`，並已納入 `test/ai100_regression.py`。
