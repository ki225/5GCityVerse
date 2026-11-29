# 5GCityVerse 最小運作 walkthrough

> 歷史操作紀錄（P3 以前）。現行安裝、操作與清除方式見 [on-prem 執行文件](../backend/onprem/README.md)。


2026-11-23（台北時間）。本頁依目前工作樹說明單一城市、單一情境、單輪 AI 決策的路徑。最小驗收需要同一情境在指定位置有可核對的 UE 連線與接收流量、AI 讀到該情境的網路需求，以及一項已授權的調整取得實際效果證據。

## 隔離單 UE 實測結果（2026-11-23 10:24 台北時間）

在獨立的 `qos-e2e` 城市，選用情境範本座標 `(3000, 6000)` 公尺的 `citizen-001`。原生 UE 完成註冊並建立 PDU session 4，向專用 N6 接收端送出固定 1.2 Mbps UDP 上行。服務目標為 1 Mbps。實驗 ID 為 `iso-20261123-citizen001-pdu01`。

| 同一 PDU、同一條連線 | 基線 | 調整後 |
| --- | ---: | ---: |
| SMF 讀回上行 AMBR | 350 kbps | 1,200 kbps |
| 送端實測 | 1.20017 Mbps | 1.20002 Mbps |
| 接收端實測 | 0.34944 Mbps | 1.19980 Mbps |
| 接收 bytes | 655,200 | 2,250,000 |
| 丟包／總包 | 1,326／1,872 | 0／1,875 |

兩側各取三個完整配對的 5 秒視窗，調整後排除過渡視窗。Codex 對話模型 GPT-6.2-astra 根據基線、送入速率及目標提出 `update_qos`，將上行 AMBR 提高到 1,200 kbps。實驗使用隔離 SMF 的原生 CAS 介面核對 session、擁有者和版本，寫入後獨立讀回。下行維持 100,000 kbps；測後已將上行恢復至原本的 100,000 kbps。接收速率增為 3.43 倍並達標。

此輪使用獨立實驗執行器及 Codex 對話做決策。更新專案金鑰後，GPT-5.5 Responses API 已成功針對同一份基線獨立提出提高上行 AMBR 的建議。該回覆是事後核對。第二次量測在另一項操作釋放測試 PDU 後中止，常設後端的 managed AI 決策與寫入尚待實機驗證。 [開啟實驗結果頁](http://127.0.0.1:5193/experiment.html)

## 常設後端重跑進度（2026-11-23 台北時間）

獨立 Kind 環境以 3 GiB 上限運作。常設後端在 MongoDB 已提交、NRF 已建立但紀錄為 `dispatch_unknown` 的狀態重啟，核對原操作後將 NRF 紀錄從 rev2 補記為 rev3 `committed`。NRF Deployment UID `1348eddf-85d0-4803-bf65-6eb27efd8ba5` 和 Pod UID `02c4ad83-dbe4-4e2c-a2e6-f20ff2abaac7` 均保留，MongoDB 保持 Ready。

同一輪後續容量採集的 Nodes watch 從 `30705` 到 `30716`，以 5 秒的伺服器時限運作，在 5.463 秒時結束且沒有 bookmark。容量相關欄位無變化，採集仍因缺少連續性證據而拒絕。後端現在會在原期限內重新採集一次完整 Kubernetes、CRI 和寫入日誌快照。另一輪正常 bootstrap 回應 HTTP 202，排程停留於 NRF 功能探測。實機只讀診斷量到 NRF Pod 開端身分讀取需 6.820 秒，NRF 的 HTTP 回應有效。功能探測已改用同一觀察期限內的剩餘時間。後續 SMF、UPF、gNB、UE 的端到端就緒尚待實機驗收。 [獨立環境 UI](http://127.0.0.1:5201/)

應用流量清查也曾在收到 bookmark 後、讀取同版本 Exact LIST 前耗盡子時限。已將這兩步合併使用採集期限。實機開端快照曾耗時 151.412 秒，原本的 180 秒整輪觀察期限在收尾前耗盡。獨立環境將觀察期限調為 420 秒，原 Commission、部署計畫及資源 UID 均已核對。新一輪通過完整啟動前採集，並建立 AMF 的 `held` 保留紀錄。AMF 寫入前檢查發現開端與收尾的來源快照不一致，回應 HTTP 409。AMF 尚未建立，NRF 與 MongoDB 的原操作紀錄均維持 `committed`。

AMF 的寫入前 Nodes watch 同樣沒有收到 bookmark，既有 `held` 分支曾將不完整結果傳給快照比較。該分支現在會在原期限內重採完整快照。後端重啟重試時，更早的實體清查因 AMF 仍為 `held` 而回報 `local_runtime_pending_writer_requires_reconciliation`。AMF 保留紀錄維持原狀，後續工作負載尚未建立。

常設流程已接上 QoS 專用候選的原生讀取驗證，以及限定同一操作、session、流量工作的模型回覆、SMF AMBR 讀回和速率前後對照。授權仍要求同一 PDU 的完整上下行保護量測及當前路徑容量。現有單上行 managed 情境缺少能產出該證據的校準接線，舊版校準只接受 legacy runtime 狀態。先前隔離實驗的量測不可用於本輪授權。

## 一、啟動系統

依 [README 正式部署流程](../README.md#on-prem-deployment) 完成城市產生、render、commission 與應用程式啟動。腳本先建立共用基礎設施並記錄所有權，接著由原生後端按相依順序建立工作負載。全套系統沿用同一個私有狀態目錄。

一鍵啟動時，`scripts/setup.sh` 會等待 WebConsole、寫入訂閱名冊、送出註冊批次，並查詢 bootstrap 狀態。手動部署時依 README 執行對應步驟。開啟 launcher 顯示的前端網址核對結果。進入情境前，確認四個 gNB 的接入證據與 20 位 UE 的註冊結果。文首的隔離實驗紀錄使用各自的城市和狀態目錄。

## 二、在指定虛擬位置產生流量

1. 進入「全城需求」，從核准 catalog 選一組 UE，填入服務、流量大小與方向、品質與連線保持。以 UE 所屬的城市位置、核准 gNB 覆蓋與 DNN／slice 對照情境。點擊地圖可查看位置，執行範圍由所選 UE 與凍結的對應決定。單 gNB 部署可驗證指定位置上已對應的 UE，跨 gNB 切換需要另有已驗證的支援。 [需求工作區](../frontend/src/city-map/components/demand/CityDemandWorkspace.tsx) · [地圖](../frontend/src/city-map/CityNetworkMap.tsx)
2. 按「保存全城需求」和「凍結已保存需求」，分別呼叫 `POST /api/scenarios/create-draft`及 `POST /api/scenarios/freeze`。伺服器會把版本、UE 對應、已核准設定和執行輸入固定下來，避免啟動時採用被修改的資料。 [需求工作區 API](../frontend/src/services/intent/cityDemandWorkspace.ts) · [後端凍結與啟動](../backend/onprem/intents/application/city_demand_workspace.py)
3. 按「啟動凍結情境」，送出 `POST /api/scenarios/start`。後端核對版本、可用 UE 及資源歸屬，取得本輪資源，依每台 UE 目前狀態重用符合條件的原生連線或建立所需 PDU session，之後啟動應用接收端與對應流量工作。 [情境啟動入口](../backend/onprem/intents/application/city_demand_workspace.py)
4. 在工作區核對每台 UE 的註冊、服務 gNB、PDU、流量工作 ID，以及 `GET /api/scenarios/readiness?roundId={roundId}` 的新鮮接收端視窗。地圖的位置來自城市資料。要證明指定位置產生了流量，需將該位置的 UE、實際連線與同輪接收端的正向封包或 bytes 對起來。Pod Ready、資料有回應、接收端視窗為零都不足以證明已有流量。 [情境 UI](../frontend/src/city-map/components/demand/CityDemandWorkspace.tsx) · [Readiness](../backend/onprem/orchestration/scenario_runs/service.py)

## 三、AI 決策、調整與 UI

1. 工作區的「提交此凍結版本供系統解析（非開始 AI 執行）」呼叫 `POST /api/intents/submit`，再以 operation ID 查看需求解析。啟動後，managed scenario 需要操作者針對同一輪明確要求 AI 決策。後端入口為 `POST /api/ai/retry-decision`，使用含 `roundId` 的 JSON 與 `Idempotency-Key`。 [需求操作](../frontend/src/city-map/components/demand/CityDemandWorkspace.tsx) · [情境協調器](../backend/onprem/runtime/scenarios/coordinator.py) · [重試路由](../backend/onprem/api/scenarios/controllers.py)
2. Runner 取同一凍結版本的需求和量測，從城市、UE／服務、gNB、PDU、UPF、接收端與資源狀態整理共享快照，供 AI 的各領域角色提出建議及異議。用 operation 的討論狀態、模型回覆與快照識別確認這次決策確實使用了模型。模型接線不可用時會回報 `model_unavailable`。 [AI 討論與決策](../backend/onprem/orchestration/managed_rounds/intent_setup.py) · [領域討論](../backend/onprem/agents/discussion/coordinator.py)
3. 獨立的授權檢查核對現在的 scope、動作政策、連線、資源預算與觀測新鮮度。現行 managed 路徑可在具備核准的 native writer 時執行 `update_qos`（透過 SMF 為既有 session 調整 QER）或 `resize_nf`（已核准 NF 的原 Pod 資源變更）。授權拒絕或資料不足時，查看原因與執行狀態。 [授權與執行](../backend/onprem/orchestration/managed_rounds/intent_setup.py) · [NF 調整](../backend/onprem/orchestration/managed_rounds/nf_capacity_actions.py)
4. 核對執行 receipt、QER 或 Pod 資源的獨立讀回，再比對調整前後的接收端量測、服務品質和連線保持。受管 gNB／UPF 選址流程會記錄模型選定的方案、各動作的原生執行結果，以及切換後的逐 UE 量測。成功寫入需有對應的後測才能證明幫助了該城市需求。 [工作區結果](../frontend/src/city-map/components/demand/CityDemandWorkspace.tsx) · [執行結果與 QER 證據](../frontend/src/onprem/components/OnpremRuntime/results/NetworkAiPanel.tsx)
5. 使用情境的停止操作，追蹤流量停止、UE 歸屬與本輪資源釋放。保留原操作 ID，便於讀回收尾狀態。 [情境 UI](../frontend/src/city-map/components/demand/CityDemandWorkspace.tsx)

## 本次實機讀取

### 2026-11-23 02:43 台北時間，追查既有情境

`sc08-107b1070-bf64-466a-821a-57b818a3bc92` 的凍結資料將 `citizen-003` 設在 `(3000, 6000)` 公尺，對應 `gnb-0-0`。情境為 eMBB、UDP 上行 1.2 Mbps，接收目標為五秒平均至少 1 Mbps。後端持有 PDU session 4 和 job `0d069208669649f9a0da929c7440083c` 的接收紀錄。實機接收端在 02:42:55 與 02:43:00 的兩個區間分別收到 622、629 個封包，約 1.194、1.208 Mbps。

先前的 `bootstrap-prerequisite-missing` 來自資源歸屬檢查。既有 round 仍持有 UE，啟動前的零 PDU／零流量條件已不適用。名冊的 `allocated` 計數無法單獨代表此情境的原生資源歸屬。這一輪的 managed AI 在上述時間回報 `awaiting_observation`、`not_started`、`not_measured`。現場尚未產生調整後效果紀錄。

修正部署後，自實機前端代理讀取 `GET /api/city/bootstrap-status` 已回 `gateReason=scenario-owns-resources` 和上述情境的 `activeScenarioId`。重啟前後核對同一 PDU、Pod UID 與 iperf 程序。新版前端在本機 `http://127.0.0.1:5193/` 顯示既有 round 及其接收紀錄。

本次以相同 round 明確要求重試 AI 決策，HTTP 202 回報 `scenario.ai_execution_or_evidence_unavailable`。服務紀錄顯示模型用量及原生操作數均為零。現有 AMBR 為上下行各 100 Mbps，情境只提供 1.2 Mbps 上行，已達 1 Mbps 目標。現場僅授權 `resize_nf`，UPF 已在核准的最低 CPU request 300m，原地 resize 未啟用，容量校準清單為空。此紀錄沒有前後資源變更可供比較。

追查 `typed_workload_reports_missing` 時，實際重讀同一 job、同一連線的原生收發紀錄。發送端每 6 秒回報，接收端每 5 秒回報。最近各 24 個視窗沒有任何一組起訖時間符合配對容差，正式 AI 評估所需的成對流量證據從這次作業啟動時就沒有產生。UI 顯示的接收端量測仍可獨立驗證。

已修正新啟動的方向性流量工作，使發送端與已配置的接收端共用 5 秒回報週期。WSL 針對啟動、傳輸及觀測視窗的 73 項回歸通過。舊作業仍沿用啟動時的 6 秒設定。

### 較早的啟動前置檢查

- `kubectl get pods -n free5gc-onprem` 看到 MongoDB、核心網、共享 UPF、選定 gNB、20 個 UE Pod 與一個應用接收端 Pod 正在運行。`GET /api/city/population` 回報 20 位居民、20 位可用、0 位已配給。Pod 狀態和名冊都需要原生證據才能證明本輪連線與流量。
- `http://127.0.0.1:5173/` 可開啟。`GET /api/system/health` 回 `degraded`，AI 憑證狀態為 `unverified`。直連後端和經前端代理的 `GET /api/city/bootstrap-status` 都回 `blocked`、`bootstrap-prerequisite-missing`、`applicationTrafficEligible=false`、`aiAdjustmentEligible=false`。`scenarioAdmission.configured=true` 只表示准入接線已配置。公開回應未定位到具體缺失的設定或證據，因此目前沒有同輪的 UE 接收流量、模型決策與資源調整效果可供實機驗收。

## 結束情境與關閉

透過 `POST /api/scenarios/end` 提交同一輪的 `roundId` 及 `Idempotency-Key`，核對釋放收據。只關閉應用程式時，將原 `runtime.json` 傳給 `scripts/stop.sh --state-file`。完整移除使用 `scripts/destroy.sh --state-dir "$STATE"`。[啟停指南](onprem-launchers.md)
