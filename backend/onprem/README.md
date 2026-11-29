# On-prem backend

5GCityVerse runs smart-city network experiments over free5GC and simulated UEs.
A scenario allocates existing residents and owns their traffic. The demand workspace freezes the
whole-city demand and runs capacity/deployment, QoS/policy and session-continuity
agents through bounded read-only discussion. An assessment never authorizes a
native change. The managed scenario can pass candidates to an independent
policy validator and a commissioned actuator. The public receipt records
authorization, native execution, and receiver effects separately. Stopping a
scenario drains its traffic and releases resident allocations.

## Modules

| Directory | Responsibility |
| --- | --- |
| [core/](core/README.md) | Shared errors, contracts, settings, time and JSON codecs, dispatch and journal identifiers. |
| [domain/](domain/README.md) | City, scenario, intent, capacity and evidence models and rules. |
| [storage/](storage/README.md) | SQLite connections, transactions, journals and repositories. |
| [runtime/](runtime/README.md) | Native clients, resource and UE control, traffic, policy, observation sources and teardown. |
| [intents/](intents/README.md) | Intent application workflows, planning, observability and operator interfaces. |
| [agents/](agents/README.md) | Domain roles, model access and bounded discussions. |
| [orchestration/](orchestration/README.md) | Application composition, commissioning, census, bootstrap and scenario workflows. |
| [api/](api/README.md) | HTTP and WebSocket endpoints, public queries and projections. |
| [operations/](operations/README.md) | Deployment, provisioning, diagnostics, calibration, collection and recovery. |

映像與 Pod 內流量服務的建置輸入分別位於 [images/](images/README.md) 和 [traffic_manager/](traffic_manager/README.md)。

## Dependency direction

The arrows show the permitted import direction between layers. The checked-in baseline records existing exceptions. Within a layer, modules may import their own features. The one cross-module exception is runtime importing storage.

```mermaid
flowchart TD
    operations --> api
    api --> orchestration
    orchestration --> agents & intents
    agents & intents --> runtime & storage
    runtime --> storage
    runtime & storage --> domain
    domain --> core
```

Run `python tools/check_dependency_boundaries.py` from the repository root to check the directory layout, static imports, literal dynamic imports and recorded layer exceptions. Source relocations change commissioning fingerprints. Historical receipts remain readable and do not authorize the changed build.

## 主應用 API

[api/app.py](api/app.py) 列出 38 條 HTTP 與 1 條 WebSocket。GET 讀取 query，POST 從 JSON body 接收命令。各路由的參數、HTTP 錯誤與獨立 listener 見 [API 參考](api/README.md)。

| 前綴 | 提供的操作 |
| --- | --- |
| `/api/system/` | 存活、健康狀態與 WebSocket 事件串流 |
| `/api/network/` | 核心網狀態、拓撲、指標、每日觀測與趨勢分析 |
| `/api/city/` | 設施、可觀測性、人口、bootstrap 狀態與啟動 |
| `/api/scenarios/` | 需求草稿、凍結、啟動、佇列、執行證據、結束與啟動對帳 |
| `/api/ai/` | 依回合要求重試 AI 決策 |
| `/api/intents/` | 提交與查詢意圖、成員、釋放、操作狀態與能力 |

## 共用檔案

| 檔案 | 用途 |
| --- | --- |
| `intents/application/service.py`、`core/contracts.py`、`core/errors.py` | 操作追蹤、跨模組執行事實與應用層錯誤 |
| `core/config_files.py`、`core/json_codec.py`、`core/time_codec.py` | 編譯配置中的記憶體單位、JSON 解碼、UTC 時間轉換 |
| `core/journal_sources.py` | 容量日誌來源清單 `CAPACITY_JOURNAL_SOURCES`（無任何 import 的葉模組，供 `storage/core/host_admission.py` 與 `domain/intents/allocation_ports.py` 共用） |
| `agents/model/model_client.py`、`agents/README.md`、`runtime/clients/native_http.py` | 模型服務用戶端與說明，以及原生 HTTP 傳輸限制 |
| `core/native_dispatch.py` | Kubernetes 異動與「尚未送出」的具型別證據，供 driver 與儲存層共同驗證 |
| `core/settings.py` | 環境設定及城市配置存取 |
