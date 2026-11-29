# Intents

應用層將需求草稿凍結為可重讀的修訂，管理 Intent 操作、准入與釋放，並為獨立的可行性檢查提供當前證據。

| 功能 | 職責與程式入口 |
| --- | --- |
| [application/](application/) | 建立、更新、凍結及啟動城市需求，處理正式 Intent 的提交、效果驗證和補償。[city_demand_workspace](application/city_demand_workspace.py)、[intent_submission](application/intent_submission.py)、[service](application/service.py)、[formal_postcheck](application/formal_postcheck.py)、[release_recovery](application/release_recovery.py) |
| [interfaces/](interfaces/) | 讀取意圖與資源設定，提供本機 operator 命令及情境流量介面。[configuration](interfaces/configuration.py)、[operator](interfaces/operator.py)、[traffic](interfaces/traffic.py) |
| [observations/](observations/) | 將裝置、工作階段、NF 負載與資源讀值繫結到決策所用快照。[native_collection](observations/native_collection.py)、[session_bindings](observations/session_bindings.py)、[nf_load](observations/nf_load.py) |
| [observability/](observability/) | 彙整服務目標、決策脈絡與量測義務，供觀測及效果比較。[context](observability/context.py)、[metrics](observability/metrics.py)、[context](observability/context.py) |
| [planning/](planning/) | 以預算和權限限定候選動作，驗證容量、部署位置及對既有服務的影響。[bounded_planner](planning/bounded_planner.py)、[feasibility](planning/feasibility.py)、[capacity_policy_validator](planning/capacity_policy_validator.py)、[proposals](planning/proposals.py) |
| [sources/](sources/) | 依指定城市版本讀取需求來源，將凍結的修訂對應到啟動輸入。[city_demand_source](sources/city_demand_source.py) |

人口交易由 [storage/intents](../storage/intents/population.py) 持有。容量校準及即時讀取由 [runtime/resources](../runtime/resources/path_capacity.py) 提供。HTTP 參數及操作查詢見 [API](../api/README.md)，Unix socket 命令見[本機操作指南](../../../docs/operator-local.md)。
