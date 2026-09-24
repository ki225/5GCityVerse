# 5GCityVerse HTML 風格前端改版：完整修改清單與串接設計

> 文件狀態：**尚未實作，供改版排程、分工與驗收使用**  
> 技術方向：保留現有 React／TypeScript／Zustand／API／WebSocket／free5GC／AWS EKS 技術底座，將前端改造成 `b5g-network-slicing-learning-lab.html` 的視覺與五步學習流程。  
> 分析日期：2026-07-20

## 1. 改版決策

本次改版應採用以下原則：

1. **外觀與操作流程以指定 HTML 為準**：頂部列、session bar、左右雙欄、拓樸、五步旅程、策略卡、baseline、AI 分析／套用及 SLA 結果頁。
2. **資料與行為以現有系統為準**：所有 `Live`、流量、延遲、遺失率、NF Pod、切片比例、AI 動作與驗證結果，都必須來自現有 REST API、WebSocket、free5GC、Prometheus、EKS、iperf3 或 UE-TUN probe。
3. **不要直接把單檔 HTML 放進 iframe，也不要把 inline JavaScript 搬進正式系統**。應將 HTML 拆成 React 元件，讓現有 store、API、授權、session 隔離、i18n、錯誤處理及測試繼續有效。
4. **畫面狀態不得自行假造**：前端只負責呈現與短暫動畫；流程是否完成、方案是否套用、SLA 是否達標，都由後端狀態或具來源的量測決定。

## 2. 目標架構

```text
瀏覽器
└─ React + TypeScript + Tailwind/CSS
   ├─ LearningLabShell（HTML 風格外框）
   ├─ LiveTopologyPanel（HTML 視覺 + 現有 snapshot 資料）
   ├─ ExperimentJourney（五步狀態機）
   ├─ Zustand appStore（單一前端狀態來源）
   ├─ REST service
   │  ├─ 情境送出／狀態／render ACK
   │  ├─ free5GC status／metrics
   │  └─ reset；未來可加 approve／reject
   └─ WebSocket service
      ├─ network_snapshot
      ├─ free5gc_status／slice_update／pod_event
      └─ runtime／agent／verification events

AWS/API 後端
├─ API Gateway / WebSocket API
├─ Python backend orchestration
├─ AgentxG 規則式決策與驗證
├─ DynamoDB execution/session state
├─ EKS Kubernetes workloads
├─ free5GC control/user plane
└─ Prometheus + iperf3 + UE-TUN evidence
```

## 3. 保留、改寫與新增的範圍

### 3.1 原樣保留或只做小幅調整

- `frontend/src/services/api.ts`：保留既有 REST 呼叫、session headers、授權錯誤處理。
- `frontend/src/services/websocket.ts`：保留重連、browser session、execution 過濾與訊息分派。
- `frontend/src/services/networkSnapshot.ts`：保留 snapshot normalization。
- `frontend/src/store/appStore.ts`：保留真實 runtime 狀態；新增學習旅程需要的 derived state 與 baseline／after 比較資料。
- `frontend/src/types/index.ts`：保留現有契約，增補 UI round／comparison 型別。
- Access gate、語言選擇、API token、runtime busy 與多分頁 session 隔離。
- 後端 scenario trigger、status、runtime priming、render ACK、Agent 執行、SLA verification 與 reset 流程。

### 3.2 需要重構

- `frontend/src/App.tsx`：由「左側 Canvas + 右側四頁籤」改為 HTML 的 `topbar + sessionbar + two-column layout`。
- `EventConsole`、`AgentPanel`、`SliceDashboard`：保留邏輯與 selector，拆出可供五個 step page 重用的子元件；舊頁籤殼層移除或降為 engineering drawer。
- `CanvasCityMap`：保留資料計算與互動能力，但視覺改為 HTML 的端點、gNB、5GC CP/UP、Data Network 與切片策略層。
- `index.css`／Tailwind theme：導入 HTML 的色彩、surface、shadow、切片色與 panel styles，移除固定深色 Canvas 風格依賴。

### 3.3 需要新增

建議新增以下目錄：

```text
frontend/src/components/LearningLab/
├─ LearningLabShell.tsx
├─ LabTopBar.tsx
├─ RuntimeSessionBar.tsx
├─ ExperimentJourney.tsx
├─ ExperimentStepNav.tsx
├─ topology/
│  ├─ LearningTopology.tsx
│  ├─ ScenarioEndpoints.tsx
│  ├─ RanColumn.tsx
│  ├─ FiveGcRuntime.tsx
│  ├─ SliceAllocationPanel.tsx
│  ├─ FlowEvidence.tsx
│  └─ NfExplainer.tsx
├─ steps/
│  ├─ ScenarioStep.tsx
│  ├─ StrategyStep.tsx
│  ├─ BaselineStep.tsx
│  ├─ AnalysisApplyStep.tsx
│  └─ OutcomeStep.tsx
├─ evidence/
│  ├─ EvidenceBadge.tsx
│  ├─ RuntimeStatusDrawer.tsx
│  └─ MeasurementSource.tsx
└─ hooks/
   ├─ useExperimentJourney.ts
   ├─ useRoundComparison.ts
   └─ useTopologyViewModel.ts
```

## 4. 完整前端修改清單

### FE-001：重建應用外框

修改 `frontend/src/App.tsx`：

- 保留語言選擇、access gate、WebSocket 啟動、free5GC status polling 與 runtime busy banner。
- 將四個 workspace tabs 改成 `LearningLabShell`。
- 頂部顯示品牌、系統名稱、free5GC、EKS、WebSocket 與證據狀態。
- 主區改為 HTML 的雙欄：左側拓樸、右側五步旅程。
- 工程狀態、Learning Center、完整事件 log 改放 topbar 按鈕、drawer 或 modal，不要遺失現有能力。
- 桌面寬度維持雙欄；小於建議 breakpoint 時改成單欄，不採用 HTML 的 `min-width: 1180px`。

驗收：授權、語言、WebSocket、status polling 仍正常，四頁籤移除後所有核心功能都有新入口。

### FE-002：建立統一視覺 token

修改 `frontend/src/index.css`、`tailwind.config.js`：

- 建立 `--bg`、`--surface`、`--ink`、`--muted`、`--line`、`--shadow`。
- 固定切片顏色：eMBB 藍、URLLC 紅、mMTC 綠、V2X 橘。
- 建立 panel、chip、status、risk、success、pending、missing 共用樣式。
- 支援 `prefers-reduced-motion`，關閉粒子、脈動與階段動畫。
- 檢查小字與白底對比，不直接照搬 HTML 中 6.5–9px 的極小字級；正文至少 12–14px，關鍵數值至少 14px。

驗收：色彩語意跨情境、拓樸、策略、SLA 結果一致，WCAG AA 對比通過。

### FE-003：Runtime Session Bar

新增 `RuntimeSessionBar.tsx`：

- 情境名稱來自 `activeScenarios`，不是拼接 HTML 預設文字。
- 執行倒數由每個 scenario 的 `startedAt`／`endsAt` 推導。
- `free5GC Live` 僅在 `free5gcStatus.connected === true` 顯示。
- `WebSocket` 由 `wsConnected` 決定 connected／reconnecting／offline。
- 證據來源取自 `metrics.dataSource` 與 `metrics.evidenceLevel`。
- runtime busy、blocked、missing evidence 必須顯示警告，不能維持綠燈。
- 保留「重設」，串 `resetSimulation()` 與 `waitForResetCompletion()`。

關於「暫停」：現有後端沒有可證明的 runtime pause 契約。第一階段應移除該按鈕或改名為「暫停畫面動畫」，不得讓使用者以為 free5GC／iperf3 已暫停。真正 runtime pause 需新增後端能力，詳見 BE-003。

### FE-004：HTML 風格拓樸改造

新增 `LearningTopology.tsx`，但重用 `CanvasCityMap` 中的 view-model 邏輯：

- Endpoint 卡片：由情境設定與 `activeScenarios` 決定啟用／停用。
- Endpoint UL／DL、latency、loss：由 `networkSnapshot.edges` 依 `scenario`、`sliceType` 聚合。
- gNB：由 topology node 與 Pod／metrics evidence 呈現；不能固定寫「健康」。
- CP NF：AMF、SMF、PCF、NSSF、UDM/AUSF、NRF 由 `podComponents`／Pod runtime 呈現 running／desired／missing。
- UPF：由 `metrics.upfPodCount`、UPF component、PDU Session、GTP 與 user-plane edge 呈現。
- Data Network：依 active user-plane edges 顯示連通或缺失。
- CP／UP 線型：沿用現行 `plane`、`protocol`、N2／N3／N4／N6／SBI 資料。
- 點擊 NF 後沿用現行 `NF_ROLE` 說明「收到什麼、做什麼、交給誰」。
- 保留縮放／平移；若改成 DOM/SVG，需維持窄螢幕可用性。

建議實作：以 React DOM + SVG connector 呈現 HTML 版配置；Canvas 保留為可切換的 engineering topology。DOM/SVG 對卡片、tooltip、ARIA 與 responsive 較友善。

### FE-005：切片策略層

新增 `SliceAllocationPanel.tsx`：

- 顯示 none／static／AI proposed／AI applied 四種狀態。
- static 比例由實際 store／後端回傳，不能固定假設 25% × 4。
- proposed allocation 取自 `agentDecision.selectedPlan`。
- applied allocation 只在成功 action／slice update／verification 後顯示。
- 每個切片顯示 `load`、session、throughput、source、evidence level 與 SLA health。
- proposed 與 applied 使用不同標籤與底色，避免把建議當成已套用。

### FE-006：五步導覽與鎖定規則

新增 `ExperimentStepNav.tsx` 與 `useExperimentJourney.ts`。

不可直接使用 HTML 的 `maxUnlockedPage` 本地變數；step 狀態要從後端／store 推導：

| UI Step | 顯示條件 | 完成條件 |
|---|---|---|
| 1 設定情境 | 無 active execution | 情境與策略合法，使用者按送出 |
| 2 選擇策略 | 可與 Step 1 同頁或緊接其後 | `sliceStrategy` 已選並送出鎖定 |
| 3 建立基準 | execution 建立、runtime priming | 已收到具 execution 關聯的 measured-before／observed traffic evidence |
| 4 分析與套用 | baseline 完成 | 非 AI：本輪執行完成；AI：decision／plan／action／verification 依序更新 |
| 5 比較成效 | verification 或 terminal status | baseline 與 after 至少具明確 evidence／missing 狀態 |

補充：指定 HTML 是五頁，但情境與策略由後端同一次 `triggerCityEvents()` 送出。前端可以保留兩個視覺步驟，實際到 Step 2 按「開始實驗」時一次送出，避免改動現有 trigger contract。

### FE-007：Step 1 情境設定

將 `EventConsole` 中的情境資料與輸入邏輯拆至 `ScenarioStep.tsx`：

- 支援 concert、typhoon、accident、medical、iot_surge 多選。
- 保留各情境 scale 最小值、最大值、預設值與說明。
- 固定市民基礎流量永遠清楚顯示，不當成可關閉特殊情境。
- 卡片顯示主要 slice，但補充「情境可能同時使用其他服務」的現有說明。
- selected scenario 立即同步左側 endpoint 預覽，但此時標示「設定預覽」，不可顯示 Live。

### FE-008：Step 2 策略選擇與送出

新增 `StrategyStep.tsx`：

- none、static、ai 三選一。
- 使用現有 `setSliceStrategy()`，送出後以 `submittedSliceStrategy` 鎖定。
- 按下開始時呼叫：

```ts
triggerCityEvents({
  cityResidents,
  sliceStrategy,
  scenarios: selectedScenarios.map(({ eventType, eventScale }) => ({
    eventType,
    eventScale,
  })),
})
```

- 保存回傳的 batch `executionId`、各 event execution IDs 與 duration。
- 送出期間顯示 submitting；成功後進 runtime priming；失敗則留在本頁並顯示後端 human-readable error。
- `SESSION_BUSY` 不得吞掉，應顯示共享核心網正被使用。

### FE-009：Step 3 真實 Baseline

新增 `BaselineStep.tsx`：

- 倒數以後端 scenario window 為準；不是前端固定 180 秒。
- 觀察卡顯示每個 slice／scenario 的 UL、DL、latency、loss、load、evidence count。
- `runtime_priming` 顯示「建立流量中」。
- `runtime_primed.observedBeforePlanning === true` 才顯示 baseline 已建立。
- 等待前端真正畫出 measured bearer 後，沿用 `acknowledgeTrafficRendered(executionId)`，讓後端解除 planner gate。
- 如果 `missingScenarios` 非空，顯示缺失證據並阻止宣稱 baseline 完成。
- AI 策略時明確標示「AI 尚未介入，現在收集調整前證據」。

### FE-010：Step 4 AI 分析與套用

新增 `AnalysisApplyStep.tsx`，將 `AgentPanel` 的內容重排為 HTML 階段：

1. 讀取 baseline：由 observations／runtime prime evidence 判斷。
2. 找出瓶頸：顯示 observation、risk、hypotheses。
3. 產生方案：顯示 selected plan、rejected plans、expected outcome。
4. 套用策略：逐一顯示 `actions[].status` 與 HTTP status。
5. 驗證：顯示 verification、verification summary、validation report。

前端動畫只能跟隨真實訊息進度，不能使用 `setInterval` 自動把步驟變成成功。

現況限制：目前未查到正式的 approve／reject API，AI pipeline 可能在方案產生後自行繼續執行。若畫面必須完全符合 HTML 的「使用者按套用後才變更網路」，需要 BE-001 人工核准閘門。在 BE-001 完成前，按鈕只能顯示「查看執行進度」，不可假裝控制了後端。

### FE-011：非 AI 策略流程

- none：顯示共享資源執行摘要，不顯示 AI inference 或 AI apply。
- static：顯示固定分配執行摘要，不顯示 AI reasoning。
- 僅 `submittedSliceStrategy === 'ai'` 顯示 AI 分析與方案。
- 保留現有後端「non-AI 不產生 agent decision」契約。

### FE-012：Step 5 Baseline／After 比較

新增 `OutcomeStep.tsx` 與 `useRoundComparison.ts`：

- 支援「調整前／本輪結果」切換。
- 比較單位為 scenario + direction + primary metric，不以全網平均取代。
- eMBB 主要比較 throughput；URLLC 主要比較 latency／reliability；mMTC 比較 loss／connection evidence；V2X 比較 latency／loss。
- 每個數值旁顯示 measurement source、evidence level、timestamp。
- 狀態至少包含 pass、fail、pending、missing、stale、not-applicable。
- 本輪結論必須由 validation report 或 SLA evaluator 推導；不可用 HTML 固定字串。
- 保留現有 report 產生能力，增加下載 JSON／Markdown（若目前只在畫面生成，先以前端 Blob 下載實作）。

### FE-013：證據狀態抽象化

新增共用 `EvidenceBadge`：

```ts
type EvidenceState =
  | 'measured'
  | 'aggregate'
  | 'estimated'
  | 'pending'
  | 'missing'
  | 'stale'
  | 'unavailable'
```

- `measured` 才可使用「實測」。
- `connected` 只代表連線，不等於有測量值。
- `aggregate`／`estimated` 不可包裝成 per-scenario measured。
- 超過 freshness threshold 的 snapshot 顯示 stale。
- 缺失值顯示 `—` 與原因，不以 0 假裝量測結果。

### FE-014：工程資訊保留

新增 drawer／modal：

- 系統狀態：free5GC、EKS、WebSocket、API、Pod。
- 控制面訊號與 event log。
- 完整 Agent action／verification details。
- free5GC WebUI 連結。
- Learning Center。

HTML 學習畫面保持簡潔，但不能刪除現行工程診斷入口。

### FE-015：重設流程

- `resetDemo()` 不再只清本地 DOM。
- 先呼叫 `resetSimulation()`，取得 reset ID。
- 使用 `waitForResetCompletion()` 顯示後端進度。
- 完成後才執行 store reset、清除 round comparison 並回 Step 1。
- reset failed／expired／runtime busy 必須保留錯誤與復原建議。

## 5. Store 與型別修改清單

### ST-001：新增 UI draft state

建議在獨立 `experimentStore` 或現有 `appStore` 新增：

```ts
interface ExperimentDraft {
  cityResidents: number
  scenarios: ScenarioTriggerConfig[]
  sliceStrategy: 'none' | 'static' | 'ai' | null
}
```

draft 與 submitted state 必須分開，送出後不可讓 UI 編輯中的值污染執行中 round。

### ST-002：新增 round state

```ts
interface ExperimentRoundState {
  batchExecutionId?: string
  executionIds: string[]
  submittedAt?: number
  submittedDraft?: ExperimentDraft
  baselineSnapshot?: RoundEvidenceSnapshot
  afterSnapshot?: RoundEvidenceSnapshot
  proposedAllocation?: SliceAllocation
  appliedAllocation?: SliceAllocation
  terminalStatus?: 'completed' | 'blocked' | 'failed' | 'cancelled'
}
```

### ST-003：建立 derived journey selector

新增純函式：

```ts
deriveJourneyState(appState, roundState): {
  currentStep: 1 | 2 | 3 | 4 | 5
  unlockedSteps: number[]
  phase: JourneyPhase
  reason?: string
}
```

UI 不得自己決定後端階段，只能透過 selector 映射。

### ST-004：保存 baseline 與 after

- baseline 應在 planner/apply 之前取得，且帶 execution correlation、timestamp、source、evidence level。
- after 應在 verification 階段取得。
- 不可只保存 `metricsHistory[0]`／最後一筆，因為 polling、WebSocket 與其他 session telemetry 可能混入。
- 若現有 payload 已含 `observedBeforePlanning`／validation report，優先從該 payload 建立 comparison；不足時再做 BE-002。

### ST-005：避免雙重資料來源

- `networkSnapshot` 是拓樸 flow 的 canonical source。
- `free5gcStatus.metrics`／`getMetrics()` 用於全域 runtime 卡片。
- WebSocket `metrics_update` 目前不應自行合成 topology edge，維持現行行為。
- `slice_update` 更新 slice 狀態，但 applied allocation 必須等真實 action／verification evidence。

## 6. 現有 REST API 串接表

| 使用場景 | 現有前端函式 | HTTP | 新畫面使用位置 |
|---|---|---|---|
| 送出多情境與策略 | `triggerCityEvents()` | `POST /api/scenario/trigger` | Step 2 開始實驗 |
| 查執行狀態 | `getSimulationStatus(executionId)` | 現有 scenario status route | reload fallback、WebSocket 中斷時 polling |
| 流量已畫面呈現 ACK | `acknowledgeTrafficRendered()` | status/ack route | Step 3 measured bearer render 完成後 |
| 目前 metrics | `getMetrics()` | `GET /metrics/current` | session bar、全域 runtime、fallback |
| free5GC 狀態 | `getFree5gcStatus()` | `GET /free5gc/status` | 拓樸、NF、PDU、slice、evidence |
| slice status | `getSliceStatus()` | 現有 slice route | Step 4／5 fallback |
| 啟動重設 | `resetSimulation()` | 現有 reset route | topbar 重設 |
| 查 reset | `getResetStatus()` | reset status route | reset progress |

`triggerCityEvents()` 現有 request body 已包含：

```json
{
  "city_residents": 180000,
  "slice_strategy": "ai",
  "locale": "zh-TW",
  "scenarios": [
    { "event_type": "concert", "event_scale": 80000 },
    { "event_type": "typhoon", "event_scale": 1200000 }
  ]
}
```

所有 REST 呼叫繼續使用 `sessionHeaders()`，維持 browser session 與 access token 契約。

## 7. WebSocket 串接表

| WebSocket type | Store 行為 | HTML 風格畫面 |
|---|---|---|
| `pod_event` | `applyPodEvent` | NF Pod health／running count |
| `agent_decision` | `setAgentDecision` | Step 4 observations、方案、預期效果 |
| `agent_action` | `updateAgentAction` | Step 4 套用階段與成功／失敗 |
| `slice_update` | `updateSlices` | 切片 load、session、allocation 狀態 |
| `event_started` | orchestration/log | session bar、Step 3 等待狀態 |
| `runtime_priming` | `setRuntimePrime(running)` | 建立情境流量中 |
| `runtime_primed` | runtime evidence | baseline 是否觀測完成、missing scenario |
| `event_blocked` | blocked／停止模擬 | 全頁錯誤與復原操作 |
| `event_reset` | idle／clear active | 回 Step 1 |
| `free5gc_status` | `setFree5gcStatus` | NF、PDU、metrics、slice、連線狀態 |
| `network_snapshot` | normalize + store | Endpoint、edge、UL/DL、latency、loss、5QI |

保留現有 `isForeignExecutionMessage` 過濾：其他瀏覽器的 Agent workflow 不得出現在本輪五步旅程；共享 EKS／free5GC telemetry 可以顯示，但必須標為全域 runtime，不可誤認為本輪 evidence。

## 8. HTML 畫面欄位與真實資料映射

| HTML 欄位 | 正式資料來源 | 無資料時 |
|---|---|---|
| free5GC Live | `free5gcStatus.connected` | Offline／Unknown |
| WebSocket | `wsConnected` | Reconnecting／Offline |
| 執行窗 | scenario `startedAt`／`endsAt` | Waiting，不顯示假倒數 |
| Endpoint UL/DL | correlated `networkSnapshot.edges` | `—` + missing evidence |
| latency | edge／UE-TUN probe／validation report | 顯示來源；無來源不填 0 |
| packet loss | edge／UE-TUN probe／iperf evidence | `—` |
| PDU Session | `metrics.pduSessionCount` | unavailable |
| GTP traffic | `metrics.gtpPacketsPerSec` | unavailable |
| UPF Pod | `metrics.upfPodCount`／podComponents | unknown |
| slice load | `SliceStatus.load` | pending |
| allocation | submitted config／selectedPlan／applied action | proposed 與 applied 分開 |
| AI reasoning | `AgentDecision` observations／hypotheses／plan | waiting／not applicable |
| apply progress | `AgentAction.status` | pending／failed／skipped |
| SLA result | verification／validationReport | pending／missing |

## 9. 必要的後端增補項目

### BE-001：人工核准閘門（若要完全符合 HTML）

現況沒有找到可供 UI 核准／拒絕方案的正式 API。若需求是「AI 只產生建議，使用者按下套用後才改網路」，需要：

1. 將 AI pipeline 拆成 `PLAN_READY` 與 `APPLYING` 兩段。
2. 在 DynamoDB execution record 儲存 plan、version、owner browser session、expiry 與 `AWAITING_APPROVAL`。
3. 新增：
   - `POST /api/scenario/{executionId}/approve`
   - `POST /api/scenario/{executionId}/reject`
4. approve body 帶 `planVersion`，後端用 conditional update 防止重複或過期套用。
5. 驗證 access token、browser session ownership、execution terminal state 與 runtime lease。
6. approve 成功後才執行 PCF／SMF QoS、UPF/EKS 調整與 verification。
7. WebSocket 新增 `plan_ready`、`plan_approved`、`plan_rejected`、`apply_started`。
8. timeout 時預設 fail closed：不套用變更，標記 expired。

若暫不做 BE-001，第一版 UI 必須忠實顯示現行自動 pipeline，不應提供假的「套用計畫」控制。

### BE-002：Round comparison 契約

若現有 `AgentDecision.validationReport` 不能完整提供逐情境 baseline／after，新增：

```http
GET /api/scenario/{executionId}/comparison
```

建議回傳：

```json
{
  "executionId": "...",
  "strategy": "ai",
  "baseline": {
    "capturedAt": "...",
    "source": "eks+ue-tun-probe",
    "evidenceLevel": "measured",
    "scenarios": []
  },
  "after": {
    "capturedAt": "...",
    "source": "eks+ue-tun-probe",
    "evidenceLevel": "measured",
    "scenarios": []
  },
  "allocation": {
    "before": {},
    "proposed": {},
    "applied": {}
  },
  "validation": {
    "status": "passed",
    "remainingIssues": []
  }
}
```

後端必須在 baseline 與 verification 時持久化 immutable snapshot，不能由前端事後從共享 metrics 猜測。

### BE-003：暫停／取消

真正 pause 需要同時處理 iperf3 job、UERANSIM bearer、Agent worker、runtime lease 與 timer，風險高。建議：

- 不實作 pause；改提供「取消本輪」。
- 新增 `POST /api/scenario/{executionId}/cancel`。
- cancel 必須清理 execution-scoped workload，但保留 baseline resident traffic。
- WebSocket 發 `event_cancelled`，前端顯示 cancelled 並允許 reset／新一輪。

若只暫停前端動畫，按鈕必須明確寫「暫停動畫」，不可寫「暫停模擬」。

### BE-004：狀態機契約固定化

將 backend status 對外固定為 enum，避免 UI 解析 log 文字：

```text
DRAFT
QUEUED
RUNTIME_PRIMING
BASELINE_OBSERVED
PLANNING
AWAITING_APPROVAL（選配）
APPLYING
VERIFYING
COMPLETED
BLOCKED
FAILED
CANCELLED
RESETTING
```

每個狀態應帶 `updatedAt`、`executionId`、`reason`、`progress` 與 evidence summary。

## 10. 背後技術說明

### React + TypeScript

- HTML 外觀拆成可測試元件，而不是用 DOM query 與 `onclick`。
- TypeScript 保證情境、策略、metrics、snapshot、Agent decision 與 evidence contract 一致。
- React 只根據 store state render，不直接操作 element class 或 `innerHTML`。

### Zustand

- 作為 REST、WebSocket、拓樸、五步旅程的單一前端狀態來源。
- 使用 selector 與 derived state 降低不必要 re-render。
- draft、submitted round、global telemetry 分層，避免跨 session 或跨 round 污染。

### REST API

- 負責具命令語意或可查詢的操作：trigger、status、ACK、metrics、reset、未來 approve／cancel／comparison。
- 每次呼叫都帶 access token 與 browser session headers。
- POST 使用 idempotency／execution ID 或 conditional update 避免重複套用。

### WebSocket

- 負責即時推送 Pod、slice、snapshot、runtime、Agent 與 verification 事件。
- 斷線時由 REST polling 補狀態；重連後不得重新執行命令。
- 事件需帶 execution ID，前端只接收本 tab round 的 workflow 事件。

### free5GC

- AMF／SMF／PCF／NSSF／UDM／AUSF／NRF／UPF 是實際核心網功能來源。
- SMF／PCF／UPF 的 QoS／path／QER 等執行結果應反映在 Agent action 與 verification。
- PDU session、registration、GTP 與 OAM evidence 用於拓樸和結果頁。

### AWS EKS／Kubernetes

- 承載 free5GC NF、UERANSIM、iperf3、metrics collector 等 workload。
- Pod desired／running、scale、deployment status 映射到 NF runtime 卡片。
- execution ID label 用於隔離、查詢與清理本輪資源。

### Prometheus／iperf3／UE-TUN

- Prometheus 適合全域資源與聚合 metrics。
- iperf3／UE-TUN probe 提供使用者面 throughput、latency、loss 證據。
- 每個數值必須攜帶 source、timestamp、evidence level 與 scenario correlation。

### DynamoDB／執行狀態

- 保存 execution、browser session、runtime lease、Agent plan/action、verification、reset job。
- 若新增人工核准，使用 conditional write 與 plan version 避免雙擊、過期或跨 session 套用。

## 11. 測試修改清單

### 單元測試

- `deriveJourneyState`：每個 backend phase 對應正確 step 與鎖定狀態。
- `useRoundComparison`：pass／fail／pending／missing／stale。
- topology view model：edge 依 scenario、slice、plane 正確聚合。
- evidence badge：source 與 evidence level 不誤標。
- strategy：non-AI 不顯示 AI flow；submitted 後不可改策略。
- proposed／applied allocation 不混用。
- reset：後端完成前不回 Step 1。

### 元件測試

- ScenarioStep 多選、scale bounds、基礎市民流量。
- StrategyStep request body 與錯誤顯示。
- BaselineStep 只有收到 measured evidence 才完成。
- AnalysisApplyStep action failed／skipped／verified。
- OutcomeStep baseline／after 切換與 evidence source。
- 語言、鍵盤、dialog、tab order、ARIA live。

### API／WebSocket 契約測試

- trigger request／response。
- foreign execution WebSocket 被過濾。
- network snapshot normalization。
- ACK 只在 measured bearer render 後送出。
- reconnect 不重複 trigger／approve。
- 401／403 清除授權並回 access gate。
- session busy、blocked、reset failed 都有對應 UI。

### E2E 測試

至少驗證：

1. none 策略完整跑完，無 AI decision。
2. static 策略完整跑完，allocation 固定且有真實結果。
3. AI 策略先 baseline、再 plan、apply、verify、outcome。
4. multi-scenario batch。
5. WebSocket 中斷後 REST fallback。
6. free5GC offline／evidence missing。
7. 兩個 browser session，workflow 不互相污染。
8. reset／cancel 後可開始新一輪。
9. desktop、tablet、mobile responsive。
10. 中英文切換不破版。

## 12. 部署與遷移順序

### Phase 0：契約凍結

- 列出現有 orchestration status、WebSocket type、API response。
- 補齊缺少的 execution correlation 與 evidence metadata。
- 決定是否實作人工核准 BE-001。

### Phase 1：新外框與拓樸

- 建立 LearningLabShell、theme、session bar、HTML 風格 topology。
- 保留舊四頁籤 behind feature flag。
- 先只接 read-only store，不改後端行為。

### Phase 2：Step 1–3

- 搬移情境／策略控制。
- 串 `triggerCityEvents`、runtime priming、render ACK、baseline evidence。
- 完成 reset 與錯誤狀態。

### Phase 3：Step 4–5

- Agent decision/action/verification 映射。
- baseline／after 比較與報告。
- 若選擇人工核准，同步完成 BE-001。

### Phase 4：工程功能與相容性

- 搬移 Learning Center、系統狀態、event log、free5GC WebUI。
- 完成 responsive、i18n、accessibility、reduced motion。

### Phase 5：切換與移除舊 UI

- feature flag 先給測試環境與小比例使用者。
- 對照同一 execution 在新舊 UI 的 metrics、slice、Agent 與結果一致性。
- E2E 與真實 AWS 驗證通過後，新 UI 成為預設。
- 保留一個 release 的 rollback flag，再移除舊 workspace shell。

## 13. 建議的 Feature Flag

```text
VITE_LEARNING_LAB_UI=true
VITE_MANUAL_PLAN_APPROVAL=false
VITE_ENGINEERING_TOPOLOGY=true
```

- `VITE_LEARNING_LAB_UI`：新舊 UI 切換。
- `VITE_MANUAL_PLAN_APPROVAL`：只有 BE-001 上線後才能啟用。
- `VITE_ENGINEERING_TOPOLOGY`：保留現有 Canvas engineering view。

## 14. 完成定義

改版只有在以下條件全部成立時才算完成：

- 視覺與操作已轉為 HTML 的雙欄與五步學習流程。
- 所有 Live、metrics、SLA、Pod、AI action、結果都能追溯到現有後端或新增正式契約。
- 沒有使用 HTML 的固定成功數值、假 WebSocket、假 AI timer 或本地 `maxUnlockedPage` 作為真實狀態。
- none、static、AI 三種策略路徑都通過 E2E。
- baseline 與 after 具 execution correlation、source、timestamp、evidence level。
- proposed 與 applied 明確分離。
- free5GC offline、evidence missing、session busy、blocked、reset failed 都不會顯示成功。
- 中英文、responsive、keyboard、reduced motion 可用。
- 舊工程能力有新入口，沒有因視覺改版而消失。
- AWS 實際部署驗證通過，且 rollback flag 可用。

## 15. 建議優先順序摘要

| 優先度 | 項目 | 原因 |
|---|---|---|
| P0 | App shell、五步狀態機、真實資料映射 | 決定改版是否只是換皮，或真正保留系統能力 |
| P0 | baseline／after execution evidence | 是學習實驗與結果可信度的核心 |
| P0 | proposed／applied／verified 分離 | 防止誤導使用者 |
| P0 | error／missing／busy／reset | 雲端真實環境必備 |
| P1 | HTML 風格 DOM/SVG topology | 建立主要視覺體驗 |
| P1 | Agent reasoning 與 action 階段化 | 提升 AI 可解釋性 |
| P1 | Outcome comparison 與報告 | 完成學習閉環 |
| P1 | responsive、i18n、accessibility | 保留現行產品成熟度 |
| P2 | 人工核准閘門 | 若要完全重現 HTML「按套用才變更」才需要 |
| P2 | 真正 runtime pause | 跨 UERANSIM／iperf3／Agent／lease，成本與風險高 |

## 16. 最終建議

應將指定 HTML 視為**視覺規格與學習流程規格**，而不是新的技術實作。正式版本仍由 React 元件產生相同畫面，透過 Zustand 接收 REST 與 WebSocket 狀態，再把 free5GC、EKS、Prometheus、iperf3／UE-TUN 與 Agent verification 的真實資料放進 HTML 風格元件。

第一版可以完全改出 HTML 外觀，並沿用現有自動 orchestration；若產品需求堅持「使用者看完 AI 方案、按下套用後才真正改網路」，則必須把 BE-001 人工核准閘門列為同一版本的後端工作，不能只做一顆沒有實際控制能力的前端按鈕。
