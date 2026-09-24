# 5GCityVerse 前端畫面修改清單

> 狀態：**尚未實作**  
> 修改方向：保留現有 React、TypeScript、Zustand、REST API、WebSocket、free5GC 與 AWS EKS 技術底層；前端畫面及操作流程改成 `b5g-network-slicing-learning-lab.html` 的形式。

## 1. 整體頁面配置

- 修改 `frontend/src/App.tsx`。
- 將目前「左側拓樸＋右側四個頁籤」改成 HTML 的頁面結構：
  - 頂部系統列。
  - 實驗執行狀態列。
  - 左側即時網路拓樸。
  - 右側五步實驗流程。
- 保留現有語言選擇、Access Gate、WebSocket 啟動、free5GC 狀態輪詢及 runtime busy 提示。
- 不直接嵌入單檔 HTML，也不使用 iframe；以 React 元件重建相同版型。
- 原本的系統狀態、事件紀錄與工程資訊改放在 drawer 或 modal，避免主要畫面過度複雜。

## 2. 頂部系統列

- 新增 `frontend/src/components/LearningLab/LabTopBar.tsx`。
- 顯示：
  - 5GCityVerse 品牌。
  - B5G Network Slicing 學習實驗室名稱。
  - free5GC 連線狀態。
  - AWS EKS runtime 狀態。
  - WebSocket 狀態。
  - 中英文切換。
  - Learning Center 與工程資訊入口。
- 狀態文字由現有 store 產生，不能固定顯示 `Live` 或 `Connected`。

## 3. 實驗執行狀態列

- 新增 `frontend/src/components/LearningLab/RuntimeSessionBar.tsx`。
- 顯示本輪選擇的情境、execution ID、執行階段、剩餘時間及量測來源。
- 情境名稱從 `activeScenarios` 組合。
- 剩餘時間使用實際 `startedAt`／`endsAt` 計算，不固定寫死 180 秒。
- 重設按鈕串接現有 `resetSimulation()` 與 `waitForResetCompletion()`。
- 目前沒有真正暫停 free5GC／UERANSIM／iperf3 的後端功能，因此不顯示「暫停模擬」；若需要，只能明確命名為「暫停畫面動畫」。

## 4. 拓樸節點排列方向

- 拓樸排列必須與指定 HTML 相同，固定由左至右呈現：

```text
情境／UE Endpoint ↔ gNB／RAN ↔ 5GC（CP + UP）↔ Data Network
```

- 左側：一般市民、AR 演唱會、颱風、交通事故、急診、IoT 等 Endpoint。
- 中間偏左：單一 gNB／RAN 節點。
- 中間偏右：AWS EKS／free5GC 區域。
- 最右側：Data Network／Internet／MEC。
- 不沿用現行拓樸中較自由的節點散佈方式。
- 節點位置以固定欄位語意排列，畫面縮放時只改尺寸及間距，不改變邏輯順序。

## 5. UL／DL 合一呈現

- 每一組節點之間只畫一條雙向通道，不分成兩條相反方向的線。
- 連線使用 `↔` 或方向中立的流動效果，表示該鏈路同時承載 UL 與 DL。
- UL／DL 數值放在同一個連線資訊區，例如：

```text
UL 18 Mbps · DL 93 Mbps
```

- 資料仍分別取自：
  - `FlowEdgeState.uplinkMbps`
  - `FlowEdgeState.downlinkMbps`
- 合一只影響畫面呈現，不會把兩個數值加總成同一個無方向指標。
- 線條粗細可依 `uplinkMbps + downlinkMbps` 或較大方向的流量決定，但 tooltip 必須保留兩個原始值。
- 不再使用兩組反向箭頭或兩條平行線表示 UL 與 DL。

## 6. 簡化 User Plane／Control Plane

- 主學習拓樸只保留能幫助理解的 UP／CP 差異，不顯示完整工程連線網。
- User Plane 主路徑固定呈現：

```text
Endpoint ↔ gNB ↔ UPF ↔ Data Network
```

- Control Plane 簡化呈現：

```text
gNB ↔ 5GC Control Plane
```

- 5GC Control Plane 內以群組卡片顯示：
  - AMF
  - SMF
  - PCF
  - NSSF
  - UDM/AUSF
  - NRF
- 不在主畫面繪製所有 NF 之間的 SBI 網狀連線。
- 不在主畫面同時展開 N2、N4、SBI 的每一條細線。
- 主畫面只標示關鍵介面：
  - gNB ↔ Control Plane：N2／Control。
  - gNB ↔ UPF：N3／User Plane。
  - UPF ↔ Data Network：N6。
- N4、SBI、NEF 等詳細連線移到 NF tooltip 或工程拓樸 drawer。
- 現有 Canvas 工程拓樸保留為「詳細拓樸」模式，主學習畫面不刪除其資料能力。

## 7. 拓樸連線合併規則

- 新增 topology view-model，將現有多條 `networkSnapshot.edges` 合併成 HTML 所需的簡化連線。
- Endpoint ↔ gNB：依 `scenario` 合併該情境的 UL／DL、latency、loss 與 evidence。
- gNB ↔ Control Plane：合併該 execution 的 N2／控制面活動，只呈現是否有控制訊號及最近觀測時間。
- gNB ↔ UPF：合併 N3 user-plane edges，顯示總 UL／DL 與 5QI。
- UPF ↔ Data Network：合併 N6 user-plane edges，顯示總 UL／DL 與連通狀態。
- 同一條簡化連線如果包含多個切片：
  - 以分段色帶或小型 slice chips 顯示。
  - 不重複繪製四條完全重疊的線。
- 合併後仍保留 `evidenceCount`、`lastObservedAt`、`evidenceLevel`，避免失去證據資訊。

## 8. Endpoint 卡片

- 新增 `frontend/src/components/LearningLab/topology/ScenarioEndpoints.tsx`。
- 每個 Endpoint 顯示：
  - 情境名稱與圖示。
  - 對應 Slice。
  - 使用者／裝置規模。
  - UL／DL 合併資訊。
  - 主要體驗指標。
  - SLA 狀態。
- 未選情境降低透明度，但保留節點位置，避免拓樸跳動。
- 未開始實驗時顯示「需求預覽」，不能把需求值標示為實測流量。
- 沒有量測證據時顯示 `—`、等待或缺失，不以 `0` 代替。

## 9. gNB／RAN 節點

- 新增 `frontend/src/components/LearningLab/topology/RanColumn.tsx`。
- 主畫面只呈現一個 gNB 節點，與指定 HTML 一致。
- 所有 Endpoint 連到同一個 gNB，再由 gNB 連往 5GC。
- 顯示 gNB runtime、active scenario 數及主要鏈路狀態。
- 點擊後顯示現有 NF role 說明，明確註明 gNB 屬於 RAN，不是 5GC NF。

## 10. 5GC Control Plane 與 User Plane 區塊

- 新增 `frontend/src/components/LearningLab/topology/FiveGcRuntime.tsx`。
- 外層以 AWS EKS Cluster／free5GC Runtime 大卡片包住。
- Control Plane 顯示為一組簡化 NF Pod 卡片。
- User Plane 獨立顯示 UPF 卡片。
- NF 卡片顯示 running／desired Pod 與健康狀態。
- UPF 額外顯示：
  - UPF Pod 數。
  - PDU Session。
  - GTP traffic。
  - 合計 UL／DL。
- 控制面 NF 間的完整 SBI 關係只在展開說明中顯示。

## 11. Data Network 節點

- Data Network 固定放在拓樸最右側，與指定 HTML 一致。
- 只透過 UPF 連接，不直接連到 Control Plane NF。
- 顯示 Internet／MEC 或目前後端提供的 Data Network 名稱。
- 連通狀態由 N6／user-plane edge evidence 決定。

## 12. 切片資源配置區

- 新增 `frontend/src/components/LearningLab/topology/SliceAllocationPanel.tsx`。
- 放在拓樸下方，使用 HTML 的橫向分段比例條。
- 顯示 eMBB、URLLC、mMTC、V2X 配置比例。
- 分別標示：
  - 目前配置。
  - AI 建議配置。
  - 已套用配置。
- `selectedPlan` 只能顯示為「建議」。
- 收到成功 action、slice update 及 verification 後才能顯示為「已套用」。

## 13. 五步實驗流程

- 新增 `frontend/src/components/LearningLab/ExperimentStepNav.tsx`。
- 將原本四個頁籤改成：
  1. 設定情境。
  2. 選擇策略。
  3. 基準模擬。
  4. 分析與套用。
  5. 比較成效。
- 步驟解鎖由 `orchestrationStage`、runtime evidence、Agent action 與 verification 決定。
- 不使用 HTML 中純前端的 `maxUnlockedPage` 作為正式狀態。

## 14. Step 1：設定情境

- 將 `EventConsole.tsx` 的情境卡拆到 `steps/ScenarioStep.tsx`。
- 改成 HTML 的卡片排版。
- 保留多選、規模設定、最大值與最小值驗證。
- 一般市民基礎流量獨立顯示並保持啟用。
- 選取卡片時同步更新左側 Endpoint 預覽。

## 15. Step 2：選擇策略

- 新增 `steps/StrategyStep.tsx`。
- 顯示無切片、固定切片、AI 動態切片三張策略卡。
- 顯示策略配置預覽與說明。
- 按「開始實驗」時呼叫現有 `triggerCityEvents()`。
- 送出成功後鎖定策略，直到本輪重設。
- `SESSION_BUSY`、授權錯誤及後端失敗直接顯示在本步驟。

## 16. Step 3：基準模擬

- 新增 `steps/BaselineStep.tsx`。
- 顯示 runtime priming、流量觀測與 baseline 建立狀態。
- 各切片指標改成 UL／DL 同卡呈現。
- 收到真實 `runtime_primed` 及 measured bearer evidence 後才完成。
- 沿用 `acknowledgeTrafficRendered(executionId)`。
- AI 模式下顯示「AI 尚未介入，正在收集調整前證據」。

## 17. Step 4：分析與套用

- 將 `AgentPanel.tsx` 的資料拆到 `steps/AnalysisApplyStep.tsx`。
- 依序呈現：
  - 讀取基準。
  - 找出瓶頸。
  - 產生方案。
  - 執行變更。
  - 驗證結果。
- 使用現有 `AgentDecision`：
  - `observations` 顯示觀測。
  - `hypotheses` 顯示原因。
  - `selectedPlan` 顯示建議。
  - `actions` 顯示執行進度。
  - `verification` 顯示驗證。
- 階段進度必須跟隨 WebSocket／後端狀態，不能用 timer 自動成功。
- none／static 策略不顯示 AI 分析與執行階段。

## 18. Step 5：比較成效

- 將 `SliceDashboard.tsx` 的結果資訊拆到 `steps/OutcomeStep.tsx`。
- 提供「基準／本輪結果」切換。
- 逐情境顯示：
  - UL／DL 合併欄位。
  - 主要 SLA 指標。
  - 調整前。
  - 調整後。
  - 達標／未達標。
  - 量測來源與時間。
- 結論由 `verificationSummary` 或 `validationReport` 產生，不使用 HTML 固定結果。

## 19. 系統資訊與 Learning Center

- 原本的系統狀態頁籤改為工程資訊 drawer。
- 保留 free5GC、EKS、WebSocket、Pod、API、控制面訊號及 event log。
- 保留 `LearningCenter.tsx`，改由頂部按鈕開啟。
- 保留現有完整 Canvas 拓樸作為工程詳細模式。

## 20. Store 修改

- 修改 `frontend/src/store/appStore.ts`。
- 新增或整理：
  - 尚未送出的情境草稿。
  - 已送出的情境與策略。
  - batch execution ID。
  - baseline snapshot。
  - after snapshot。
  - AI proposed allocation。
  - applied allocation。
  - 五步流程衍生狀態。
- 新增 topology view-model selector，將多條真實 edge 聚合成 HTML 的四段簡化連線。
- global runtime telemetry 與本輪 execution evidence 分開，避免其他 session 的資料被當成本輪結果。

## 21. API 與 WebSocket 串接

- 情境送出：沿用 `triggerCityEvents()`。
- 執行狀態：沿用 `getSimulationStatus()`。
- 流量畫面確認：沿用 `acknowledgeTrafficRendered()`。
- 即時 metrics：沿用 `getMetrics()`。
- free5GC 狀態：沿用 `getFree5gcStatus()`。
- 重設：沿用 `resetSimulation()` 與 `waitForResetCompletion()`。
- 拓樸更新使用：
  - `network_snapshot`。
  - `free5gc_status`。
  - `pod_event`。
  - `slice_update`。
- AI 流程使用：
  - `agent_decision`。
  - `agent_action`。
  - `runtime_priming`。
  - `runtime_primed`。
  - `event_blocked`。
- 保留現有 browser session 與 execution ID 過濾。

## 22. 響應式與可及性

- 桌面使用 HTML 的左右雙欄。
- 平板與手機改成拓樸在上、實驗流程在下。
- 不使用 HTML 的固定 `min-width: 1180px`。
- 避免 7–9px 極小文字。
- 所有步驟、卡片、NF 說明與 modal 支援鍵盤操作及 ARIA。
- 支援 `prefers-reduced-motion`，關閉流量與脈動動畫。
- 所有新增文案使用現有 `useLocale()` 提供中文與英文。

## 23. 前端測試

- 測試拓樸節點固定排列為 Endpoint ↔ gNB ↔ 5GC ↔ Data Network。
- 測試每段拓樸只有一條雙向通道。
- 測試 UL／DL 顯示在同一連線資訊區，但數值仍分開。
- 測試 CP／UP 簡化後不顯示完整 SBI 網狀連線。
- 測試 N2、N3、N6 的簡化路徑正確。
- 測試多條 edge 聚合後 throughput、latency、loss 與 evidence 正確。
- 測試 none、static、AI 三種流程。
- 測試缺失證據、WebSocket 斷線、runtime busy、blocked 與 reset failed。
- 測試桌面、平板、手機及中英文版面。

## 24. 最終畫面結果

- 拓樸節點順序與指定 HTML 相同。
- 所有主要連線使用單一雙向通道。
- UL／DL 合併在同一個視覺元件呈現。
- User Plane 只突出 Endpoint ↔ gNB ↔ UPF ↔ Data Network。
- Control Plane 簡化成 gNB ↔ 5GC CP，NF 內部細節移到展開說明。
- 左側保持即時拓樸，右側改成五步學習實驗。
- 畫面外觀遵循 HTML，但所有數值及狀態仍由現有系統真實提供。
