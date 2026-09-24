# B5G Network Slicing 學習實驗室與現行前端介面差異分析

> 比較基準：`C:\Users\user\Downloads\b5g-network-slicing-learning-lab.html` 與本專案 `frontend/src` 現行實作  
> 分析日期：2026-07-20  
> 分析範圍：前端定位、資訊架構、操作流程、網路拓樸、切片策略、AI 決策、SLA 呈現、真實資料、教學效益、技術維護性與可及性。

## 1. 執行摘要

兩者不是單純的「新版與舊版外觀差異」，而是產品目標不同：

- **指定 HTML 是教學型實驗教材**：把使用者帶過「設定情境 → 選策略 → 建立基準 → 分析／套用 → 比較成效」五個連續步驟，強調控制變因、前後對照及最後結論。
- **現行系統是連接真實 free5GC／EKS 的操作與觀測工作台**：左側長駐真實城市網路拓樸，右側以事件設定、AI 決策、5GC 儀表板及系統狀態四個工作區呈現實際執行狀態。

指定 HTML 的最大效益，是讓初學者更容易理解「為何要切片、三種策略有何不同、AI 改善了什麼」；現行系統的最大效益，是能提供真實執行、即時量測、證據來源、工作階段隔離、失敗狀態與工程觀測能力。

因此最適合的方向不是用 HTML 全面取代現行前端，而是：**保留現行 React + API/WebSocket + free5GC/EKS 架構，吸收 HTML 的五步學習旅程、策略前後比較與逐切片 SLA 結論。**

## 2. 介面總覽

### 2.1 指定 HTML

![指定 HTML：B5G Network Slicing 學習實驗室](artifacts/comparison/learning-lab-input.png)

畫面採固定左右雙欄：

- 左欄長駐「Scenario Endpoint → gNB → 5GC Network Functions → UPF → Data Network」拓樸。
- 右欄是五步式實驗旅程，尚未完成前一步時會鎖住下一步。
- 頂端持續顯示情境、180 秒執行窗、free5GC／WebSocket／EKS 證據徽章，以及暫停、重設與全頁總覽。
- HTML 將 eMBB、URLLC、mMTC、V2X 用固定顏色貫穿端點、流量、資源比例及 SLA 結果。

### 2.2 現行系統

![現行前端：城市拓樸與四個工作區](artifacts/production-workspace-tabs-desktop.png)

現行版的主要結構是：

- 左欄 `CanvasCityMap`：顯示 UE／情境來源、gNB、控制面 NF、UPF、Data Network、資料面與控制面流向，支援縮放、平移及點擊 NF 說明。
- 右欄四個頁籤：事件設定、AI 決策、5GC 儀表板、系統狀態。
- 另有「認識 free5GC／5GC NF」新手導覽，包含 5GC 全貌、NF 角色與 UE 連線旅程。
- 前端會連接 API／WebSocket，定期同步 free5GC 狀態與量測；也處理語言、存取權杖、共享核心網忙碌及瀏覽器 session 隔離。

## 3. 逐項差異與效益

| 比較面向 | 指定 HTML | 現行系統 | 差異帶來的效益／代價 |
|---|---|---|---|
| 產品定位 | Network Slicing 學習實驗 | 真實 B5G 智慧城市模擬與維運工作台 | HTML 的學習目標集中；現行版涵蓋操作、觀測、教學與工程狀態，能力較完整但認知負荷較高。 |
| 核心敘事 | 以五步驟完成一輪實驗 | 以四個工作區切換不同任務 | HTML 能形成明確起點與終點；現行頁籤適合反覆查看不同狀態，但新手不一定知道正確順序。 |
| 情境設定 | 5 種情境加固定市民流量，可多選並調整規模 | 同樣具備 AR 演唱會、颱風、交通事故、急診、IoT 暴增等情境與規模設定 | 內容大致一致；HTML 將情境直接放入教學流程，現行版則提供較多說明與真實送出狀態。 |
| 策略選擇 | 無切片、固定切片、AI 動態切片三選一，立即顯示資源分配 | 支援相同三種策略，送出後鎖定；AI 工作區依策略啟用 | HTML 更早建立「對照組」概念；現行版更符合真實執行時策略不可任意變更的狀態管理。 |
| 實驗方法 | 明確先跑 baseline，再分析，再套用，再比較 | 現行 orchestration 具量測、規劃、執行、驗證階段，但分散在事件、AI 決策與儀表板 | HTML 對教學與研究方法較清楚；現行版可提供真正的執行證據。 |
| 拓樸圖 | 以教學圖解清楚分 CP／UP、NF Pod、切片配額及端點流量 | Canvas 即時拓樸，顯示控制面、使用者面、Pod runtime、節點負載、5QI 與量測來源 | HTML 靜態資訊密度高、適合截圖講解；現行版能反映環境變化、節點狀態與真實流量。 |
| 流量方向 | 各情境直接列 UL／DL Mbps、體驗與達標狀態 | 即時 edge／particle、UL／DL、控制訊號、節點負載與 stale evidence | HTML 判讀快；現行版證據層次與工程可信度較高，但需要圖例與導覽。 |
| 5GC NF 教學 | AMF、SMF、PCF、NSSF、UDM/AUSF、NRF、UPF 在主圖直接可點 | 主圖可點 NF，另有完整 Learning Center，解釋角色、介面、規格與 UE journey | HTML 將知識嵌在任務旁，學習不中斷；現行版內容更完整，且可連結 live runtime 數字。 |
| AI 決策透明度 | 分成讀取基準、找瓶頸、產生建議，以及套用前檢查、QoS、EKS、驗證五階段 | 顯示意圖、觀測、規劃、工具動作、驗證、decision timeline 與研究報告 | HTML 的階段視覺化更易懂；現行版能呈現實際動作與失敗／跳過原因，可信度更高。 |
| 人工確認 | AI 建議先顯示「尚未變更網路」，使用者按下套用才執行 | AI 工作區具方案、動作與驗證流程，依現行狀態控制可執行操作 | HTML 對「建議不等於已套用」的界線非常清楚，值得移植。 |
| SLA 結果 | 逐切片顯示 UL/DL、延遲、遺失率與達標／未達標，可切換 baseline／本輪 | 儀表板呈現 metrics history、slice allocation、SLA、證據等級及報告 | HTML 適合回答「策略有沒有效」；現行版適合回答「量測從哪來、系統現在怎麼了」。 |
| 比較結論 | 直接說明無切片、固定切片、AI 切片的差異 | 結論分散在 AI 報告、時間線與儀表板 | HTML 更利於課堂展示與成果驗收；現行版保留更多診斷細節。 |
| 真實資料 | 指標與結果由頁內常數及計時器產生 | API／WebSocket、free5GC、EKS、Prometheus、iperf3／UE-TUN 等資料來源 | 這是最關鍵差異：HTML 適合 prototype／教材，不應被視為真實量測前端；現行版才具執行與證據價值。 |
| 狀態與錯誤 | 主要是預設成功流程；有暫停、重設與步驟鎖定 | 處理 session busy、離線、等待、缺失證據、runtime busy、API 失敗與授權 | 現行版更適合多人及雲端實驗環境；HTML 的理想路徑較流暢但容易過度承諾。 |
| 多語系 | `zh-Hant`，介面以中文為主 | 中文／英文可切換 | 現行版更適合國際展示與教學。 |
| 響應式 | `.shell { min-width: 1180px; }`，偏大型桌面 | Tailwind responsive grid，窄螢幕可轉單欄，控制項具較大觸控區 | 現行版在筆電、平板與行動裝置較穩健；HTML 在小螢幕會水平溢出。 |
| 可及性 | 有部分 `aria-*`、disabled、focus-visible、reduced-motion | 使用 tab／tabpanel、dialog、aria-live、可點擊說明、鍵盤與語言控制 | 兩者都有基礎考量；現行版的語意與互動狀態較完整。 |
| 技術架構 | 單檔約 100 KB，CSS、HTML、資料與 JavaScript 全部內嵌 | React + TypeScript + Zustand + Canvas + API/WebSocket + 元件測試 | HTML 易攜帶、易展示；現行版可測試、可維護、可整合真實系統並擴充。 |

## 4. 最重要的實質差異：畫面上的「Live」不等於真的連線

指定 HTML 頂部與狀態區顯示 `free5GC Live`、`WebSocket`、`EKS + Prometheus / UE-TUN` 等徽章，但原始碼中：

- 沒有 `fetch()`、`XMLHttpRequest` 或建立 `new WebSocket(...)` 的程式。
- `WebSocket` 只出現在畫面文字。
- 模擬結果由頁內 `slices`、`before`、`allocations`、`linkPolicyStates` 等常數及 `setInterval` 計時器產生。
- 「AI inference」與「套用 free5GC／EKS」是前端階段動畫，沒有對後端發出動作。

因此該 HTML 應標示為下列其中一種，避免誤導：

1. **互動式教學原型／預期體驗（recommended）**；或
2. 接上現行 API／WebSocket 後，才升級為真實實驗介面。

現行系統則在 `frontend/src/App.tsx` 啟動 WebSocket、呼叫 free5GC status／metrics API、處理同步失敗與共享 runtime busy；`CanvasCityMap` 也會依 store 中的 snapshot、packet flow、pod runtime 與 metrics 重畫。因此兩者的證據等級不同，不能只用畫面相似度判斷功能等價。

## 5. 指定 HTML 相對現行介面的主要效益

### 5.1 對初學者

- 五步旅程將複雜系統轉成一個可完成的任務，不必先理解四個工作頁籤的關係。
- 「無切片 → 固定切片 → AI 動態切片」建立清楚的對照實驗概念。
- baseline 與 after 的切換能直接看出策略效果，不會只看到一組孤立數值。
- NF、流量、切片顏色、SLA 結果在同一視覺語言中反覆出現，降低記憶成本。
- 「AI 尚未變更網路」與「套用後才執行」能避免把推論誤認成已完成操作。

### 5.2 對教師、展示者與評審

- 每一頁都有明確教學重點，適合逐步講解與截圖。
- 最後一頁可直接回答本輪策略是否成功，以及哪個切片未達 SLA。
- 全頁設計總覽能快速檢查五個步驟與狀態是否完整。
- 結果敘事聚焦「服務是否被保護」，比只顯示總平均更容易說明 Network Slicing 的價值。

### 5.3 對產品設計

- 把「觀測工具」轉成「學習成果」，能提高首次使用完成率。
- 清楚的前後比較可作為 demo、教案與研究報告的共同輸出格式。
- 把策略選擇視為控制變因，能讓不同使用者的實驗結果更可比較。

## 6. 現行系統相對指定 HTML 的主要效益

### 6.1 真實性與可驗證性

- 量測來自實際 runtime，而不是頁內預設數字。
- 可區分 measured、aggregate、pending、missing、stale 等證據狀態。
- 可觀察 free5GC NF、PDU Session、GTP、Pod、控制面訊號及 EKS 執行狀態。
- 支援實際方案套用、驗證、失敗與跳過原因，而不只有成功動畫。

### 6.2 系統操作能力

- 具存取控制、語言選擇、WebSocket、定期狀態同步與 API error handling。
- 處理共享 free5GC 核心網被其他瀏覽器 session 使用的情況。
- 事件設定、AI 決策、量測儀表板、工程狀態可獨立反覆查看。
- AI 決策頁可產生研究摘要與決策時間線，支援工程追溯。

### 6.3 維護與擴充

- React／TypeScript 元件分工明確，狀態集中在 store，服務層封裝 API／WebSocket。
- 現有測試可驗證 event、dashboard、agent、store 與連線行為。
- Canvas topology 能依 snapshot 動態更新，不需為每種狀態手工維護一套 DOM。
- 中英雙語與 responsive layout 已納入產品架構。

## 7. 建議採用方式

### P0：應優先移植的設計

1. **在現行系統加入明確的五階段 progress**：情境設定、策略／baseline、分析、套用、成效比較；底層仍使用現行 orchestration stage。
2. **加入 baseline／after 對照檢視**：每個情境、每個方向、每個 SLA 各自比較，禁止只用整體平均掩蓋失敗服務。
3. **把「建議」與「已套用」做強烈視覺區隔**：套用前顯示 proposed，執行後才顯示 applied／verified。
4. **在一輪結束時產生簡潔結論卡**：達標情境數、退化服務、改善服務、證據來源與量測時間。

### P1：可提升學習體驗的設計

1. 將左側拓樸的 CP／UP、NF Pod、切片資源比例與 endpoint experience 整合得更直接。
2. 在情境與結果間保持一致的 eMBB／URLLC／mMTC／V2X 顏色與標籤。
3. 在現行 Learning Center 增加「為何先做 baseline」及「無切片／固定／AI」對照章節。
4. 提供「學習模式／工程模式」切換：學習模式收斂資訊，工程模式保留完整證據與診斷。

### P2：不建議原樣移植的部分

1. 不要直接採用 HTML 內的固定 metrics、固定成功結果與計時動畫。
2. 不要在尚未取得連線證據時顯示 `Live`、`已連線` 或 `實測`。
3. 不要採用 `min-width: 1180px` 的固定桌面限制。
4. 不要把整套產品重新做成單檔 inline CSS／JavaScript；應拆成現行 React 元件、store selector、service 與測試。

## 8. 建議的整合後資訊架構

```text
長駐區：城市網路拓樸 + 真實證據狀態

一輪實驗：
1. 設定情境與策略
2. 建立 baseline（真實量測）
3. 分析與提出方案（尚未套用）
4. 人工確認、執行與驗證
5. baseline / after SLA 比較與報告

輔助入口：
- 認識 free5GC / 5GC NF
- 工程觀測與事件紀錄
- 中英文切換
```

這個架構能同時保留 HTML 的教學閉環與現行系統的真實執行能力：新手沿著步驟完成一輪；工程使用者仍可展開完整的 API、NF、Pod、控制面、資料面及證據細節。

## 9. 查核依據

### 指定 HTML

- `C:\Users\user\Downloads\b5g-network-slicing-learning-lab.html`
- SHA-256：`13d1b2419836aa1b34da5f7c258a3d4eb48663c29940fc0d7cad1221b0092c87`
- 單檔約 102,827 bytes，`lang="zh-Hant"`，固定最小寬度 1180px。
- 注意：專案根目錄另有同名 HTML，但 SHA-256 不同，本報告以使用者指定的 Downloads 檔案為準。

### 現行前端主要實作

- `frontend/src/App.tsx`：應用入口、四個 workspace tabs、語言、授權、WebSocket、free5GC 狀態同步與 runtime busy。
- `frontend/src/components/CityMap/CanvasCityMap.tsx`：即時拓樸、snapshot、packet flow、Pod runtime、節點負載、縮放／平移與 NF 說明。
- `frontend/src/components/EventConsole/EventConsole.tsx`：情境、規模、切片策略、送出流程、狀態與事件紀錄。
- `frontend/src/components/AgentPanel/AgentPanel.tsx`：意圖、決策、執行動作、時間線與研究報告。
- `frontend/src/components/Dashboard/SliceDashboard.tsx`：切片指標、資源比例、歷史趨勢與 SLA。
- `frontend/src/components/LearningCenter/LearningCenter.tsx`：5GC 全貌、NF 角色與 UE 旅程。

## 10. 最終結論

指定 HTML 的價值在於**把 Network Slicing 變成一場容易理解、可以比較、能得到結論的學習實驗**；現行系統的價值在於**把同一場實驗真正連到 free5GC／EKS，並用可追溯的量測與狀態證據證明發生了什麼**。

最佳產品方向是以現行系統為技術底座，把指定 HTML 當作 UX／教學流程規格。這能避免犧牲真實性，同時顯著改善新手理解、展示敘事、策略比較與成果溝通。
