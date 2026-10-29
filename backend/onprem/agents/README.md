# On-prem AI Agents

## 模型輸出契約

- intents/model_contracts.py 從既有 ServiceIntent、ResourcePlan／PlanAction 型別與 domain 常數產生唯一模型 schema；policy ID 與 action 參數仍受本輪 authority／commissioned target 約束。
- Compiler 透過 Responses API text.format 的 json_schema、strict: true 回傳封閉的 intent／issues envelope；所有欄位 required，可選值明確使用 null。
- Planner 沿用 ResponsesToolModel，propose_resource_plans 使用 strict function schema 的 typed plans 陣列；正式路徑不再將 ResourcePlan 藏在 plans_json 字串。模型輸出仍須通過本地 schema、domain、authority、容量與 native guards，schema 合法不代表已核准寫入。
- 拒答（refusal）、未完成（incomplete）、schema 與 transport 失敗分開分類；只保存有界的 response ID、schema digest 與安全欄位路徑，不記錄原始 prompt／身分資料。
- 舊 bare intent／plans_json 僅能透過明確的 offline legacy adapter 解析；正式模型呼叫不自動降級。其他三 Agent 的工具沿用 strict schema；daily_trend 是非資源決策的文字摘要，維持文字介面。
- 本輪真 API smoke 驗證 Compiler strict envelope 與無 target 的 Planner strict tool（0 actions）。這不是新的網路 E2E 或 AI 資源改善驗收。

## 正式服務控制：共同三節點 LangGraph

`POST /api/onprem/scenario-rounds` 的正式 `intent` 交給 `CityIntentBridge → IntentService`。`IntentService._run` 實際呼叫 `graph.py:FormalIntentGraph`，把既有 journal 的 `_formal_plan`、`_formal_precheck`、`_formal_execute`、`_formal_postcheck` 分別交給三個節點。QER、UPF／應用部署及路徑 action 使用同一份 `ResourcePlan`、operation ID、所有權與補償紀錄，沒有新增 native operation engine。

```mermaid
flowchart TD
    Start((START)) --> P["planner：讀取本輪原生觀測、地理需求及固定 lessons；提出 mixed ResourcePlan"]
    P --> V["validator：precheck／postcheck／restore_check；SLA、受保護服務及原生證據"]
    V -->|核准 apply 或 hold| E["executor：既有 IntentService dispatch journal"]
    E --> V
    V -->|失敗需補償，使用原 operation| E
    V -->|完成／缺少證據／待恢復| End((END))
```

實際 Graph 只有 `planner`、`executor`、`validator`；executor 的 apply／restore 是同一個節點的不同階段。

- **資源**：部署成功必須獨立讀回 instance、Pod UID、版本與 endpoint；node／template／site 由 commissioned catalog 約束。
- **路徑**：新的 UPF／應用若要作為本輪服務改善，還需要核准的 session／endpoint／flow action。Validator 以原生 SMF、PDR／FAR、N6 路徑及精確 endpoint 接收窗口核對；只有位置縮短或 ready=true 不算效果。
- **效果**：使用安裝後的新接收窗口評估所有 intent 成員及受保護服務。UL／DL 若分開量測則保持各自原始時鐘，不能冒充同步合併窗口。沒有可用 RTT／loss 證據時回報 unknown。
- **還原**：僅在失敗、失效或明確 release 時執行。正常成功維持 desired policy；部分補償保留 recovery journal 與 leases，Validator 再獨立讀回。模型不可用不會移除既有 deterministic cleanup 義務，也不會重送不確定的 native write。

正式重新協調沿用現有入口，例如：

```http
POST /api/intents/{intent_id}/reconcile
Idempotency-Key: city-cycle-002
Content-Type: application/json
```

```json
{
  "control_options": {
    "allowed_actions": ["update_qos", "place_nf", "place_application", "assign_sessions", "bind_application_endpoint", "start_service_flows"],
    "constraints": {"max_total_instances": 6, "max_geographic_chain_km": 8}
  }
}
```

這些欄位只能縮小 operator 核准的能力，不能授予新權限。`placement-reconcile` 在 application composition 中轉接同一個正式服務；其相容 body 保留 `{ "constraints": ... }`。`GET /api/operations/{id}` 提供 `installation_verdict`、`routing_verdict`、`sla_verdict`、`restore_status`、`pending`、`recovery_required`，未知證據不輸出 passed。

配置沿用已釘選雜湊的 intent configuration：`budgets`／`targets`／`capacity_profiles` 限定能力與容量證據；`placement` catalog 限定 workload、slot、template、service_bindings；`placement_topology` 由實際 city inventory 提供站點與 cell。`placement_mode=colocated` 僅表示同一實體節點的邏輯放置，不能宣稱物理搬遷或真實距離延遲。未配置的 native controller／route／流量來源保持 not_configured。

共同 Graph 使用 `*.formal-agents.sqlite3` checkpoint／private artifacts；每個 operation 固定 lessons 快照。Validator 在 `graph_outcomes` 記錄不含原始 UE／session 身分的結果摘要。Operation journal 是 native dispatch／恢復的唯一事實來源；舊 checkpoint 不得授予新的寫入權。

目前有離線模型／原生 port doubles 的整合回歸，**尚未完成真實叢集與真實居民流量的 live 驗收**，不得把測試通過等同網路改善。


### Operator 配置連線範例

以下是合併到既有、已釘選 SHA256 的 intent configuration 的配置片段；context、native UPF ID、節點及 template 必須換成已驗證的環境值。這不是可直接啟動的完整配置，既有 budgets／targets／capacity_profiles／placement catalog 仍須配置。

```json
{
  "placement_topology": {"context": "city-cluster", "namespace": "cityverse", "configmap": "cityverse-city-inventory"},
  "providers": {
    "applications": {"origin": "http://127.0.0.1:8793", "token_file": "/run/cityverse/controller-token", "templates": ["controlled-receiver"]},
    "service_routes": {
      "context": "city-cluster", "namespace": "cityverse",
      "journal_file": "/var/lib/cityverse/service-routes.sqlite3",
      "session_targets": {"upf-ne-1": {"native_upf_id": "commissioned-upf-ne", "container": "upf", "n6_interface": "n6"}}
    }
  }
}
```

Application controller 使用另一個受 SHA256 保護的設定檔（`CITYVERSE_APPLICATION_CONTROLLER_CONFIG_FILE`／`CITYVERSE_APPLICATION_CONTROLLER_CONFIG_SHA256`）。其中 **binding_registry 必須與上面的 journal_file 指向同一份 registry**，不能各自建立不同資料庫：

```json
{
  "schema": "cityverse.application-controller/v1",
  "context": "city-cluster", "namespace": "cityverse",
  "journal": "/var/lib/cityverse/applications.sqlite3",
  "binding_registry": "/var/lib/cityverse/service-routes.sqlite3",
  "controller_token_file": "/run/cityverse/controller-token",
  "slots": {
    "video-ne-1": {"template_id": "controlled-receiver", "node_ids": ["commissioned-city-node"],
      "pod_name": "video-ne-1", "service_name": "video-ne-1", "endpoint_id": "video-ne-1", "n6_ip_cidr": "10.60.0.10/24"}
  }
}
```

上述 controller 片段還必須加入 `templates.controlled-receiver`，其內容由 `application_controller.controlled_receiver_template(approved_image, network_attachment="commissioned-n6", n6_ip_cidr="10.60.0.10/24")` 產生後寫入同一設定檔；image 須為 operator 核准的固定 digest。這個 helper 僅建立配置資料，不部署 Pod。N6 attachment、位址與 UPF 原生路由／NAT 必須已配置並能原生讀回，不能用 Pod ready 或地理座標替代。

## Legacy treatment／holdout 診斷實驗

以下 `LangGraphAgentLoop`／`native_runtime.py`／QER profile 設計屬於既有診斷模式；正式全成員服務控制使用上節 `FormalIntentGraph`，不將保留組判定混入正式 SLA。


這個目錄以 **LangGraph 管理 Planner、Executor、Validator 三個 LLM Agent**。各角色只取得自己的 knowledge、階段 tools 和必要資料；政策寫入與驗證結論仍由原生證據檢查程式決定。情境持續期間重複觀測、決策、執行與驗證，把已驗證結果記入 memory。

## 開發入口與重要元件

AI orchestration 與 LangGraph 的核心實作集中在 `backend/onprem/agents/`。三個 Agent 的節點與工具組裝定義在 [`graph.py`](graph.py)；角色模型與工具權限在 [`roles.py`](roles.py)，角色指令在 [`knowledge/`](knowledge/)。Executor 與 Validator 的原生操作／驗證邏輯分別在 [`executor.py`](executor.py)、[`validator.py`](validator.py)。

周邊整合位於同層其他目錄：[`scenarios/`](../scenarios/) 管理情境生命週期與流量量測，[`policy/`](../policy/) 提供實際 SMF／UPF QER adapter。開發新 Agent 工具時，從 `graph.py` 的角色工具組裝開始，再接到對應服務介面。

```mermaid
flowchart TD
    Start((START)) --> C["情境協調器<br/>../scenarios/coordinator.py"]
    C --> R["Runtime 組裝與原生量測橋接<br/>startup.py／native_runtime.py"]
    R --> G["三個 Agent 節點與工具組裝<br/>graph.py／state.py"]
    G --> L["LLM 角色、指令與工具權限<br/>roles.py／knowledge/"]
    G --> O["Planner 觀測工具<br/>observations.py／native_observation.py"]
    G --> E["Executor 政策操作<br/>executor.py → ../policy/"]
    G --> V["Validator 原生讀回與效果判定<br/>validator.py"]
    G --> CP[("LangGraph checkpoint<br/>流程進度")]
    G --> A[("persistence.py<br/>證據、固定快照、操作紀錄")]
    G -->|Planner 查詢／Validator 記錄| M[("memory.py<br/>跨輪彙總經驗")]
    E --> N["SMF／UPF"]
    O -->|唯讀觀測| N
    V -->|獨立讀回| N
```

Checkpoint 保存執行位置，證據庫保存量測與操作證明，memory 保存可跨輪檢索的彙總經驗；三者用途不同。以下是 Graph 實際的 Agent 路徑。

## AI orchestration 流程

```mermaid
flowchart TD
    Start((START)) --> P["planner：觀測、固定 lessons 快照、提案"]
    P --> V["validator：precheck／postcheck／restore_check、記錄 lesson"]
    V -->|提案通過或需還原| E["executor：apply／hold／restore"]
    E --> V
    V -->|下一循環| P
    V -->|完成或停止| End((END))
```

外層 StateGraph 只有 `planner`、`executor`、`validator` 三個 Agent 節點。`START`／`END` 是流程邊界；觀測、hold、學習與還原都在三個角色內完成。`validation_phase` 區分 `precheck`、`postcheck`、`restore_check`；模型工具稽核保留 `plan`、`precheck`、`apply`、`postcheck`、`restore`、`restoration`、`learn` 等內部 phase 名稱，與外層節點分開。

Planner 在同一循環封存本輪觀測、memory 情境鍵與 `lessons_ref`，`search_lessons` 重複讀取固定快照；checkpoint 重播不以新增的 lesson 取代原決策輸入。Planner 只有觀測和提案權限，歷史經驗不能授予本輪寫入權。

Executor 使用 `execute_decision(validated_ref)` 執行核准的 `apply` 或 `hold`；hold 建立無網路寫入的決策紀錄，active policy 的所有權仍保留在原安裝 action。需要還原時由 Executor 的 `restore_owned_policy` 執行，Validator 再獨立讀回。Validator 的 terminal 依序為 `check_proposal`、`check_effect`（包含 `check_execution`）、`check_restoration`，循環判定完成後由 `learn` phase 的 `record_lesson` 寫入有界彙總經驗；其他角色無經驗寫入權。

最終清理由 Graph 外的 deterministic 程序保證，不依賴 LLM 同意。錯誤、取消及一般結束仍還原本輪持有的政策；正式 runtime 的保留模式在正常循環結束後把所有權交由 coordinator 維持。純 hold 仍須最後獨立原生讀回。執行契約 `graph_version` 為 **7**，舊 checkpoint 因 digest 不符而 fail-closed，不能直接套用新流程。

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

`check_proposal` 是獨立的 terminal，必須等讀取結果收齊後才能呼叫，仍重新檢查目前身分及原生 QER。寫入／terminal 不接受與其他工具混在同一批；其他階段保持原有執行方式。freshness 工具一次取回 rows／seal，不再重複同一個讀取。

工具 handler 並行，audit／證據／畫面 target callbacks 以鎖序列化，保留每個 call 的開始、結束與 duration。前置常見流程可用一次批次讀取加一次 terminal 模型回應完成，模型仍可依結果補查，不硬性規定兩次。

並行子圖不另存 checkpoint，恢復由外層 graph 負責；前置唯讀批次可能重新執行，仍使用固定的本循環證據。執行版本為 7，舊版本 checkpoint 不套用新執行契約。對應 HTTP regression：`test/api/test_parallel_precheck_api.py`。三節點重構尚未進行新 live E2E，不能宣稱實際 LLM 已減為兩次或已解決第三輪量測後處理延遲。

流量請求可選 `trafficMode`：預設功能測試依預算分配；QoS 實驗保留原始情境負載並受操作端產生器上限限制。Planner 取得模式與 requested／applied 彙總。回合 `sla` 摘要沿用可信任的凍結目標，獨立於政策相對效果與流程結果；詳見 [流量模式](../../../docs/onprem/traffic-modes.md)。

## NF/application placement

Production `placement-reconcile` delegates to `IntentService.reconcile → FormalIntentGraph`, sharing the formal ResourcePlan and native journal. The detached `PlacementAgentLoop` and its separate placement checkpoints remain only for explicitly constructed offline compatibility tests; they are not the application composition’s production control path.

See [placement runtime and API configuration](../../../docs/onprem/nf-placement-runtime.md) for geography, workload slots, native readback, AI reconcile and current deployment limits.
