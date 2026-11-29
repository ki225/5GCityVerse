# 主應用 API

`app.create_app()` 組裝服務，[app.py](app.py) 集中宣告 38 條 HTTP 路由與 1 條 WebSocket。GET 參數放 query，POST 參數放 JSON body。帶問號的參數可省略，Idempotency-Key 放在 HTTP 標頭。草稿更新、凍結與啟動都保留 expectedRevision 檢查。

| 方法 | 路徑 | 參數 |
| --- | --- | --- |
| GET | `/api/system/live` | — |
| GET | `/api/system/health` | — |
| GET | `/api/network/metrics` | — |
| GET | `/api/network/core-status` | includeDaily? |
| GET | `/api/network/topology` | at、roundId、generation（三者同給或全省略） |
| GET | `/api/network/daily-observation` | — |
| GET | `/api/city/infra` | — |
| GET | `/api/city/observability` | — |
| GET | `/api/city/population` | — |
| GET | `/api/city/bootstrap-status` | operationId? |
| GET | `/api/scenarios/service-profiles` | — |
| GET | `/api/scenarios/current` | view? |
| GET | `/api/scenarios/queue` | requestId? |
| GET | `/api/scenarios/demand-catalog` | cityId |
| GET | `/api/scenarios/draft` | cityId、runId |
| WS | `/api/system/stream` | sessionId? |
| POST | `/api/network/analyze-daily-trend` | — |
| POST | `/api/city/start-bootstrap` | 全城使用空 body；批次使用 ueIds[] 與 Idempotency-Key |
| POST | `/api/scenarios/create-draft` | cityId、schemaVersion、requestId、cityDefinitionRef、serviceDemands |
| POST | `/api/scenarios/update-draft` | cityId、runId、schemaVersion、expectedRevision、serviceDemands |
| POST | `/api/scenarios/freeze` | cityId、runId、schemaVersion、expectedRevision |
| POST | `/api/scenarios/start` | cityId、runId、schemaVersion、expectedRevision、retryCancelledQueueId? |
| POST | `/api/scenarios/cancel-queued` | queueId |
| GET | `/api/scenarios/readiness` | roundId |
| GET | `/api/scenarios/connection-progress` | roundId、after?、limit? |
| GET | `/api/scenarios/observation-view` | roundId、after?、limit?、scenario?、view=current |
| GET | `/api/scenarios/events` | roundId、after?、limit?、cycle?、actionId?、callId?、role? |
| GET | `/api/scenarios/action-evidence` | roundId、cycle?、actionId?、callId? |
| GET | `/api/scenarios/action-logs` | roundId、cycle?、actionId?、callId?、role?、after?、limit? |
| POST | `/api/scenarios/end` | roundId；Idempotency-Key |
| POST | `/api/scenarios/reconcile-startup` | roundId、recoverWorkload?；Idempotency-Key |
| POST | `/api/ai/retry-decision` | roundId；Idempotency-Key |
| POST | `/api/intents/submit` | schemaVersion、requestId、cityDefinitionRef、scenarioDemandRef；Idempotency-Key |
| GET | `/api/intents/list` | schemaVersion?、offset?、limit? |
| GET | `/api/intents/get` | intentId |
| GET | `/api/intents/members` | intentId、offset?、limit? |
| POST | `/api/intents/release` | intentId；Idempotency-Key |
| GET | `/api/intents/operation` | operationId |
| GET | `/api/intents/capabilities` | — |

受委任城市的 health.ue 包含 bootstrap 摘要。health.runtimeUe 保留同一次擷取的完整 runtime UE 狀態；其他模式使用 health.ue。

## 觀測與錯誤

城市監看的 cityId、configDigest 與 service-profiles 回應的 cityAccessCatalog 使用同一份編譯配置。回合的 observation-view 提供 observability 與 measurements。events 支援獨立游標與動作篩選。完成情境的 releaseProof.networkContinuity 為 proven 或 unproven。

| HTTP | error | 客戶端處理 |
| --- | --- | --- |
| 503 | EVIDENCE_UNAVAILABLE | 依 Retry-After 秒數重試，目前為 5 秒。 |
| 409 | EVIDENCE_CONFLICT | 重讀狀態，確認請求的擁有者、版本或操作仍相符。 |
| 409 | MANUAL_INTERVENTION_REQUIRED | 顯示 detail 並交由操作員處理。 |

### 獨立服務

Resource controller 的路徑共用前綴 `/cityverse-resource/v1/`。兩個服務各自接受 POST JSON。下表的 T 表示 `target_id`，A 表示 T 加 `owner_id, operation_id, expected_version`，S 表示 T 加 `expected_uid, direction, budget_seconds`。

| 服務 | POST 路徑後綴 | JSON 欄位 | 作用 |
| --- | --- | --- | --- |
| Application、UPF | capabilities | subsystem（applications 或 upf） | 讀該控制器能力 |
| Application | applications/read | T | 輪詢部署結果 |
| Application | applications/endpoint-read | T | 讀取服務端點 |
| Application | applications/deploy | A、template_id、node_id | 部署應用 |
| Application | applications/drain | A | 排空應用 |
| Application | applications/remove | A | 移除應用 |
| Application | applications/restore | A、before | 還原先前狀態 |
| Application | applications/stream-probe | S | 啟動串流探測 |
| Application | applications/stream-read | S、cookie、cursor | 讀取探測進度 |
| UPF | upf/registry | 空物件 | 讀 UPF 登錄表 |
| UPF | upf/calibration-read | T | 讀取校正資料 |
| UPF | upf/read | T | 輪詢 UPF 處理結果 |
| UPF | upf/deploy | A、template_id、node_id | 排入部署 |
| UPF | upf/smf | A、accepting | 設定 SMF 接受狀態 |
| UPF | upf/prepare-drain | A | 準備排空 |
| UPF | upf/assign | A、session_keys、mode、pending_admissions? | 指派 session |
| UPF | upf/remove | A | 移除 UPF |
| UPF | upf/restore | A、before | 還原先前狀態 |

| 服務 | 方法與路徑 | 其他參數 | 作用 |
| --- | --- | --- | --- |
| AF callback | GET `/health` | — | 回報回呼服務狀態 |
| AF callback | GET `/internal/recovery-fence` | 限 loopback 且已啟用 fence | 讀復原隔離狀態 |
| AF callback | GET `/admin/actions/{action_id}` | — | 讀已登錄動作 |
| AF callback | POST `/admin/actions/{action_id}` | JSON fingerprint、uri? | 登錄動作並取得通知路徑 |
| AF callback | POST `/notifications/{action_id}/{correlation_id}` | PCF 通知 body，驗證直接連線對端 | 接收並關聯通知 |
| Pod evidence | GET `/healthz` | — | 回報證據服務存活 |
| Pod evidence | GET `/v1/evidence` | 角色由啟動參數指定 | 讀本 Pod 的 SCTP 與角色對應的 AMF 或 gNB 觀測 |

## 檔案與職責

| 檔案 | 職責 |
| --- | --- |
| `app.py` | 組裝主站、注入服務、註冊路由與中介層，主站所有 HTTP 與 WebSocket 路由 |
| `system/server.py` | 主站啟動入口 |
| `scenarios/controllers.py` | 處理情境、AI 重試與全城需求工作區的 HTTP 請求 |
| `city/city.py` | 投影城市設施與觀測資料，並處理固定居民與 UE 查詢 |
| `network/topology.py` | 目前及歷史拓撲查詢參數與快照 |
| `intents/intents.py` | 意圖與操作查詢控制器 |
| `network/resource_controllers.py` | 獨立 Application／UPF 服務組裝與命令分派表 |
| `network/policy_callback_asgi.py` | AF 通知、關聯與復原隔離 listener |
| `network/evidence_endpoint.py` | Pod 內的 HTTP 證據採集入口 |
| `system/websockets.py` | 向訂閱者發佈事件 |
| `common/http_boundary.py` | JSON 錯誤、固定本機操作者，限制 JSON 大小並讀取 query 或命令中的識別碼，記錄 HTTP 花費時間與關聯識別碼 |
| `scenarios/city_demand_requests.schema.json` | 意圖與全城需求 request schema |
| `projections/scenarios.py` | 篩選 agent 證據與日誌的公開欄位，產生討論與回合的公開回應 |
| `projections/intents.py` | 產生意圖操作的公開回應 |
| `network/query_network.py` | 網路指標快照 |
| `network/query_observations.py`、`scenarios/query_scenarios.py` | 觀測查詢與分頁、回合快照及情境查詢協調 |
| `scenarios/history_actions.py`、`network/topology.py` | 歷史動作證據、拓撲記錄與日誌查詢 |
| `README.md` | 模組入口與 API 索引 |
