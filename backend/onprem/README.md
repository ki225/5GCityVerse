# On-prem backend

地端城市模擬後端，負責情境需求、UE、原生流量與 AI 政策迴圈。採用**模組化單體**：同一個 backend process 內明確分工，K8s、5GC、LLM 等外部系統透過 adapter 存取。

## 架構與設計模式

```mermaid
flowchart LR
    UI[前端 HTTP / WebSocket] --> C[API Controllers]
    C --> S[ScenarioService / CityService]
    S --> R[Repository / RoundLedger]
    S --> A[Runtime / Evidence / LLM Adapters]
    A --> N[K8s / 5GC / Pod manager / OpenAI]
```

- **Application Factory**：`api.app.create_app()` 建立 app；測試可注入獨立 context。
- **Composition Root／Dependency Injection**：`ApplicationContext` 集中組裝服務、儲存與 adapter，持有 admission lock、coordinator 與啟停生命週期。不同 app 不共享模組層級的可變執行狀態。
- **Controller → Service → Repository**：Controller 處理 HTTP；Service 處理 admission 與用例；Repository 負責持久化。
- **Adapter**：既有 K8s、原生證據、QER、LLM 與 Pod 管理程式各有外部介接實作。API 不直接執行 kubectl 或修改 QER。

這次保留對外 API 路徑、錯誤格式、UE 上限與原生擁有權檢查。`server.py` 是啟動入口，不再存放路由、資料庫實作或服務組裝。

## Module

| 目錄／檔案 | 職責 |
| --- | --- |
| `api/` | 主服務的 app factory、Controller、HTTP 錯誤／session 轉換。`server.py` 保留 ASGI 與 CLI 啟動相容性。 |
| `application/context.py` | `ApplicationContext`；組裝服務、admission lock、啟停、維護隔離與恢復順序。 |
| `application/providers.py` | 原生 coordinator、traffic manager、觀測與政策 adapter 的組裝及啟動檢查。 |
| `application/scenarios.py` | `ScenarioService`；round 查詢／啟動／取消、UE 更新、冪等與資源衝突。 |
| `application/city.py` | `CityService`；城市事件、狀態廣播、網路讀取、每日觀測與 AI 趨勢。 |
| `application/views.py`、`errors.py` | 公開讀取模型、時間／狀態轉換與應用錯誤。 |
| `application/catalog.py` | 城市情境 catalog adapter；使用明確 package import，不修改全域 `sys.path`。 |
| `storage/` | 事件 JSON repository、正式 round ledger、AF callback store、通用唯讀 generation reader、跨程序 lock 與 recovery guard。 |
| `scenarios/` | 情境需求與 slice 分配、coordinator 生命週期，以及前端狀態呈現。詳見 [Scenarios README](scenarios/README.md)。 |
| `traffic/` | 流量規劃／量測、批次排程、iperf 能力、Pod worker 協定、socket tuning 與各控制傳輸 adapter。詳見 [Traffic README](traffic/README.md)。 |
| `capacity/` | 容量校準設定、效能／完整性判讀、收據檢查與既有 verified grant；不啟動流量，也不改變公開 API 的需求上限。 |
| `agents/` | LangGraph Planner／Executor／Validator、階段 tools、觀測與 memory。詳見 [Agents README](agents/README.md)。 |
| `policy/` | 原生 QER adapter／provider、政策 identity、共用錯誤、安全隔離與 PCF absence。詳見 [Policy README](policy/README.md)。 |
| `validation/` | 正常／受控限速驗收情境，包含安裝、原生讀回、擁有權與還原；目前 AI runtime 仍會使用。詳見 [Validation README](validation/README.md)。 |
| `runtime/` | 正式 UE controller、kubeadm／FRU driver、情境原生資源 adapter、城市 bootstrap、Pod manager、拓樸預設與共用錯誤。詳見 [Runtime README](runtime/README.md)。 |
| `evidence/` | 原生 AMF／SMF／UPF／RAN 證據收集、身分對齊、量測收據、throughput A/B 判讀及通用 round／policy 擁有權讀取。 |
| `integrations/` | OpenAI 與 NF OAM 介面。 |
| `traffic_manager/` | Pod 內常駐的 Go 管理程式，透過持續 HTTP 連線管理 iperf3。詳見其 [README](traffic_manager/README.md)。 |
| `operations/recovery/` | 現行 traffic batch 使用的通用 retired-epoch 恢復協定與 worker；歷史 gen／WSL 工具已搬至 legacy。 |
| `operations/diagnostics/`、`operations/validation/` | 網路遙測／原生 session／清理診斷，以及 functional traffic／lifecycle 驗收工具。詳見 [Operations README](operations/README.md)。 |
| `operations/provisioning/` | free5GC subscriber 建置 CLI，原 `api/subscribers.py` 搬到此處。 |
| [archive/legacy/](../../archive/legacy/README.md)（專案根目錄） | 歷史 gen 工具、事故專用 store／round ledger、舊 kind runtime、固定 commissioning 與舊 N5／frozen-oracle 政策分支。 |
| `settings.py` | API 的環境設定、state 路徑、CORS；預設設定載入專案 `.env`。 |
| [test/subsystems/onprem/](../../test/subsystems/onprem/) | 仍有用途的 subsystem 測試及 fixture，已移出正式 backend；日常 regression 僅執行 `test/api/`。 |

## 主服務 API

錯誤通常回傳 `{"error": "CODE", "detail": "..."}`；bootstrap 保留自己的巢狀錯誤格式。GET 路由同時支援 HEAD。

| 方法 | 路徑 | 功能 |
| --- | --- | --- |
| GET | `/health` | 後端／環境狀態；是否就緒讀取 `ok`，不可只判斷 HTTP 200。 |
| GET | `/api/runtime/status` | Runtime、AI 與依賴服務狀態。 |
| GET | `/api/onprem/bootstrap` | 城市基礎設施與 UE baseline 狀態。 |
| POST | `/api/onprem/bootstrap/start` | 啟動已由環境設定的城市 bootstrap。 |
| GET | `/api/onprem/ue`、`/api/onprem/ue/status` | UE 實際觀測與進度，兩條路徑互為別名。 |
| POST | `/api/onprem/ue` | 更新四個 slice 的 UE 數量；總和 0–100，0 用於停止需求。 |
| GET | `/api/onprem/scenario-rounds/current?view=full\|summary` | 目前 round、量測／清理狀態與可執行能力。 |
| POST | `/api/onprem/scenario-rounds` | 提交單一或混合情境流量需求；總和 1–100，僅允許 `ai`。 |
| POST | `/api/onprem/scenario-rounds/{round_id}/cancel` | 取消指定 round，透過原生 coordinator 清理。 |
| POST | `/api/scenario/trigger`、`/events/trigger` | 舊事件入口；kubeadm 模式拒絕此入口，改用 scenario round。 |
| GET | `/events/status/{execution_id}` | 目前瀏覽器 session 的事件狀態。 |
| POST | `/events/status/{execution_id}/traffic-rendered` | 前端確認已呈現有量測證據的流量。 |
| POST | `/events/reset` | 舊事件清理；kubeadm 模式改用 round cancel。 |
| GET | `/events/reset/{reset_id}` | 目前瀏覽器 session 的清理工作狀態。 |
| GET | `/network/slices` | Slice 狀態。 |
| GET | `/metrics/current` | 當前網路指標。 |
| GET | `/free5gc/status` | 5GC 狀態與網路 snapshot。 |
| GET | `/api/onprem/daily-observation` | 已遮蔽 UE 身分的原生觀測彙總。 |
| POST | `/api/onprem/daily-trend` | 根據新鮮且前後一致的觀測生成 AI 趨勢。 |
| WS | `/ws?sessionId=...` | Runtime／UE／事件狀態推送。 |

Round 的 `events` 固定包含 `concert`、`typhoon`、`accident`、`medical`、`iot_surge` 五個整數欄位，未使用的填 0；另有 `requestId`、`baselineUes`、`strategy`。詳細請求與 slice 對應見 [API 規格](../../docs/onprem/scenario-api-spec.md)。請求相同 `requestId` 及內容可重播；相同 ID 變更內容回傳 409。

瀏覽器事件使用 `X-CityVerse-Session-Id`，其次為 `X-Session-Id`，未提供時為 `local-session`。session 不會出現在事件查詢的公開資料。

### 獨立的內部 listener

這些不是主服務的公開路由，啟動與暴露範圍由部署控制：

| 模組 | API | 用途 |
| --- | --- | --- |
| `api/policy_callback_asgi.py` | `GET /health`、`GET/POST /admin/actions/{id}`、`POST /notifications/{id}/{token}`、`GET /internal/recovery-fence` | AF callback；management credential、真實 PCF peer 與 recovery fence 檢查保留。 |
| `api/evidence_endpoint.py` | `GET /healthz`、`GET /v1/evidence` | Pod 內 RAN／AMF 唯讀證據服務。 |
| `traffic_manager/` | `GET /healthz`、`POST /v1/control` | Pod 內常駐流量控制；包含 token 與 Pod／container 身分檢查。 |

## 開發與測試

新增功能順序：

1. 在既有 Controller 增加 API 轉換；商業規則放入相關 Service。
2. 外部操作放進現有 adapter；資料寫入使用 Repository／ledger。
3. 在 `ApplicationContext`／`providers.py` 注入依賴。不要新增可變 server 全域變數，或以測試世代命名正式功能。
4. 在 `test/api/` 驗證 HTTP／WebSocket 的輸入、輸出、狀態轉換與錯誤。共用 fixture 放 `conftest.py`，不從其他 `test_*.py` 匯入新 fixture。

從專案根目錄執行：

```sh
python -m backend.onprem.api.server
python test/api_regression.py --output .tmp/api-regression-new
```

既有 `uvicorn backend.onprem.api.server:app` 與 `test/ai100_regression.py --output ...` 仍可使用；後者現在只轉呼叫 API regression。測試使用暫存 store 與外部 adapter 替身，不啟動 WSL、K8s、iperf3 或付費模型。

日常 regression 只執行 API suite。歷史 round 專用測試與舊 server 全域變數測試已移除／取代；其餘 subsystem 測試按功能需要個別執行。`test/ai100_live_e2e.py` 與 traffic manager smoke 工具保留，live E2E 需另外明確執行；API 通過不代表原生 AI／QER 閉環驗收通過。

Subscriber CLI 使用 `python -m backend.onprem.operations.provisioning.subscribers`；網路診斷與驗收工具使用 `operations.diagnostics`／`operations.validation`。歷史事故工具改為 `python -m archive.legacy.operations.recovery.<module>`；固定身分與原檢查仍保留。

正式 UE store 不再因 generation 數字剛好是 263 而要求歷史遷移。既有復原 journal／sidecar 仍會被檢查；只有確實存在歷史紀錄時，才載入 legacy verifier。這不會清除紀錄或自動解除未完成的復原狀態。

歷史 round 專用的 17 個恢復／退役方法已從正式 ledger 移到 `archive/legacy/scenarios/round_ledger.py`；維運工具明確使用該 adapter。正式 ledger 仍會辨識既有未完成維護標記，避免搬檔後忽略擁有權。

正式啟動不再載入舊 Planner／AdaptiveAgentLoop、frozen oracle 或 N5 政策；這些實作保留在 `archive/legacy/`。LangGraph 的三個角色直接使用 `ResponsesToolModel`。共用 `PolicyBlocked`、canonical identity 與 fleet lease 檢查已抽出，流量與 QER 程式不需匯入舊政策實作。

目前限制：城市 catalog 仍共用 cloud app 的資料定義；舊 kind 事件入口、歷史政策及恢復只在相應分支延遲載入。少量歷史 schema 欄位仍需辨識，以免忽略尚未完成的持久化工作。本次不改寫資料庫 schema，也沒有重載正在運行的 backend。
