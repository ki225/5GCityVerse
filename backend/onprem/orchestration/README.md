# Orchestration

主應用在建立服務時注入使用者設定、資料庫與原生讀寫介面。情境啟動、AI 調整與資源釋放共用回合身分和持久化收據。

| 功能 | 職責與程式入口 |
| --- | --- |
| [composition/](composition/) | 組裝 ApplicationContext、服務與 adapter，管理 ASGI 啟停。[bootstrap](composition/bootstrap.py)、[intent_service](composition/intent_service.py)、[runtime_lifespan](composition/runtime_lifespan.py)、[bootstrap](composition/bootstrap.py) |
| [commission/](commission/) | 管理應用准入與居民配置，將人口變更接到意圖及情境。[admission](commission/admission.py)、[intent_population](commission/intent_population.py) |
| [census/](census/) | 在同一觀測範圍內擷取開端、城市事實與收尾資料，建立每日及啟動快照。[collection](census/collection.py)、[city_capture](census/city_capture.py)、[city_model](census/city_model.py)、[daily_snapshot](census/daily_snapshot.py) |
| [city_bootstrap/](city_bootstrap/) | 按委任配置部署及核對城市設施，續行啟動並分批派送居民註冊。[bootstrap_runtime](city_bootstrap/bootstrap_runtime.py)、[registration_lifecycle](city_bootstrap/registration_lifecycle.py) |
| [scenario_runs/](scenario_runs/) | 排程凍結需求，協調啟動、流量及釋放並保存各階段收據。[service](scenario_runs/service.py)、[startup](scenario_runs/startup.py)、[city_lifecycle](scenario_runs/city_lifecycle.py) |
| [managed_rounds/](managed_rounds/) | 組裝決策輸入、執行獲准動作、核對效果，必要時按收據回復。[intent_setup](managed_rounds/intent_setup.py)、[managed_plan_execution](managed_rounds/managed_plan_execution.py)、[revert](managed_rounds/revert.py) |
| [observations/](observations/) | 提供設施、意圖及拓撲查詢，合併同時進行的相同觀測。[city_reads](observations/city_reads.py)、[intents](observations/intents.py)、[topology](observations/topology.py)、[city_reads](observations/city_reads.py) |

App factory 及 HTTP 參數處理位於 [api](../api/app.py)。具體網元寫入與讀回由 [runtime](../runtime/README.md) 提供。
