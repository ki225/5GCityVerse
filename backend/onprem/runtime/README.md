# Runtime

Runtime 接收具備所有權及期限的命令，向原生服務寫入，並以當前原生身分、版本和讀回資料確認結果。

| 功能 | 職責與程式入口 |
| --- | --- |
| [clients/](clients/) | 限制原生 HTTP 傳輸並分類失敗。[native_http](clients/native_http.py)、[errors](clients/errors.py) |
| [sources/](sources/) | 擷取 Kubernetes、CRI、RAN、SMF 與 UPF 的觀測，依範圍與時限核對結果。[observation_scope](sources/observation_scope.py)、[native_session_reader](sources/native_session_reader.py)、[upf_url](sources/upf_url.py)、[service_route_registry](sources/service_route_registry.py) |
| [resources/](resources/) | 查核主機容量並執行應用及 UPF 的部署、路由變更和原生讀回。[path_capacity](resources/path_capacity.py)、[bootstrap_window](resources/bootstrap_window.py)、[service_routes](resources/service_routes.py)、[upf_control](resources/upf_control.py) |
| [ue/](ue/) | 依委任名冊派送註冊、核對 UE 身分、執行重附著並調整各網路段的延遲規則。[registration_driver](ue/registration_driver.py)、[registration_evidence](ue/registration_evidence.py)、[reattach_operation](ue/reattach_operation.py)、[latency_reconcile](ue/latency_reconcile.py) |
| [scenarios/](scenarios/) | 協調啟動、續行、工作負載與取消，保存派送與讀回之間的狀態。[coordinator](scenarios/coordinator.py)、[native_round_resources](scenarios/native_round_resources.py)、[round_startup](scenarios/round_startup.py)、[engine](scenarios/engine.py) |
| [traffic/](traffic/) | 依回合租約啟停收發工作，讀取接收端視窗、RTT 和封包數。[continuous](traffic/continuous.py)、[manager](traffic/manager.py)、[interval_evidence](traffic/interval_evidence.py)、[application_probe](traffic/application_probe.py) |
| [policy/](policy/) | 處理待准入會話、PCF 回呼與政策釋放。[pending_admission](policy/pending_admission.py)、[absence](policy/absence.py)、[city_release](policy/city_release.py) |
| [teardown/](teardown/) | 按目前擁有者及原生證據排空資源，核對未啟動或未建立會話的清理條件。[owned](teardown/owned.py)、[pre_session_compensation](teardown/pre_session_compensation.py) |

註冊、PDU、應用流量各有獨立的身分和讀回條件。不確定的寫入保留其操作身分，由協調器對帳。停用分段延遲模型時，啟用流程只清理已記錄的規則。[UE 驅動與延遲模型](UE_RUNTIME.md) · [原生釋放契約](OWNED_NATIVE_TEARDOWN.md)
