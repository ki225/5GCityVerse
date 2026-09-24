# B5G Network Slicing 前端修改與部署驗收報告

更新日期：2026-07-20

## 1. 本次完成項目

- [x] 主拓樸改為 `情境／UE → gNB → 5GC → Data Network` 的單一閱讀方向。
- [x] 每個情境只保留一條雙向鏈路，以 `↔` 合併呈現方向，UL 與 DL 數值仍分開量測與標示。
- [x] 5GC 主圖簡化為 `CP · Control Plane` 與 `UP · User Plane`，控制面只列必要 NF，使用者面聚焦 UPF。
- [x] 清楚標示 N2（控制面）、N3／N6（使用者面），避免把 CP／UP 混成多條難以閱讀的路徑。
- [x] 前端改為五步學習流程：設定情境、選擇策略、基準模擬、分析與套用、比較成效。
- [x] 保留既有 EventConsole、AgentPanel、SliceDashboard 與後端 API／WebSocket 串接，不重寫底層模擬技術。
- [x] 步驟切換時元件維持掛載，避免正在進行的模擬輪詢、Agent 報告或驗證流程因換頁中斷。
- [x] 新增工程資訊抽屜，將 free5GC、WebSocket、資料來源、Pod 與事件記錄由學習主畫面分離。

## 2. 串接方式

前端仍透過既有 API Gateway 與 WebSocket State Bridge 讀取真實系統狀態。拓樸元件只轉換既有 store 中的 `packetFlows`、`slices`、`metrics`、`pods` 與 `activeScenarios`：

1. 同一情境的上行與下行封包流先依情境彙整。
2. UI 使用同一條 duplex lane 呈現，保留 UL Mbps、DL Mbps、latency、packet loss 與 evidence count。
3. N3、N6 依既有 protocol／flow id 彙整；N2 使用控制面 evidence 呈現。
4. 五步流程由真實 orchestration stage、active scenarios、Agent decision 與 round report 狀態推進，不以純前端動畫假造完成狀態。

## 3. 驗證結果

| 驗證項目 | 結果 | 證據 |
|---|---|---|
| TypeScript／Vite production build | 通過 | 606 modules transformed，正式 bundle 產生成功 |
| Vitest | 通過 | 11 test files、159 tests passed |
| 本機桌機與手機瀏覽器 | 通過 | Playwright 驗證拓樸、五步驟、工程抽屜與 responsive 畫面 |
| CloudFront 前端部署 | 通過 | [正式網址](https://d3gyqtg9dnti35.cloudfront.net)；invalidation 已完成 |
| 正式 API CORS／權杖 | 通過 | OPTIONS 回應 204；正式權杖可通過 authorizer |
| 正式 WebSocket | 通過 | 工程資訊記錄顯示 Connected to State Bridge |
| free5GC／UERANSIM 核心網 | 尚未完成 | SMF 重建 digest 與 reviewed digest 不一致，部署安全閘門拒絕未審核映像 |

## 4. 畫面效益

- 學習者可由左至右理解完整資料路徑，不必同時追蹤多條 UL／DL 箭頭。
- CP／UP 的責任邊界更清楚，並保留 N2、N3、N6 與真實量測證據。
- 情境、策略、基準、分析與成果成為連續任務，降低原本分頁切換造成的認知負擔。
- 工程資訊仍可追查真實執行狀態，但不再遮蔽主要教學流程。
- free5GC 不可用時畫面明確顯示 Offline，不以假資料或動畫誤導使用者。

## 5. 尚待處理

核心網完整啟用前，需由維護者審核新建 SMF 映像內容與 digest；確認後更新專案的 reviewed digest，再續跑既有部署流程。未完成這項審核前，不應繞過安全閘門或宣稱 free5GC／UERANSIM 已跑通。
