# Runtime

這裡只放目前原生執行路徑需要的程式。

| 檔案 | 職責 |
| --- | --- |
| `ue.py` | UE intent／SQLite store、證據驗證、controller 與 reconcile 生命週期。 |
| `kubeadm.py` | 具有目標與擁有權檢查的 Kubernetes UE driver。 |
| `free_ran_ue.py` | FRU Pod manifest 與 driver。 |
| `device_sessions.py` | 受限的原生 device compiler 與 commissioned profile；正式 AI 路徑選 FreeRAN 單 PDU。 |
| `round_resources.py` | 情境對 UE／Pod／receiver 的原生資源 adapter、身分／視窗驗證與釋放證據；由 coordinator 呼叫。 |
| `bootstrap.py` | 檢查並啟動城市基礎設施與 UE baseline。 |
| `traffic_manager.py` | Pod 常駐流量管理程式的容器與 image 設定。 |
| `topology.py` | 共用 slice／IP pool／IMSI 起點／receiver 位址等部署預設；不包含實測結果或情境需求人數。 |
| `errors.py` | 共用錯誤類別，不依賴任何 K8s／歷史實作。 |

通用工具已分開：

- [`storage/readonly.py`](../storage/readonly.py)：既有 UE ledger 的唯讀存取與 generation 解碼。
- [`storage/locks.py`](../storage/locks.py)：跨程序排他 lock。
- [`storage/recovery_guard.py`](../storage/recovery_guard.py)：辨識實際 journal／sidecar；一般 generation 不走事故專用分支。
- [`evidence/ownership.py`](../evidence/ownership.py)：round／policy 擁有權唯讀證據。

原本的 `gen263_*.py`、`exceptional_recovery.py`、`local_kubernetes.py` 已移至 [`archive/legacy/runtime/`](../../../archive/legacy/runtime)。gen11／17／27／30／263 的專用 store 方法亦移到該處的 `generation_store.py`。

一般操作可以跨過 generation 263；generation 是流水號，不代表發生了歷史事故。既有未完成的復原紀錄仍會阻止操作，不會因檔案搬移而被忽略。

部署預設與 image digest 仍保留；這次拆分沒有變更網路拓樸或 UE 流量設定。驗證只執行 `test/api/`，未重載 live backend。

正式 AI composition 由 `kubeadm.configured_driver()` 讀取與 IntentService 相同的
digest-pinned 配置，選擇 `FreeRanKubeadmDriver` 與相符的 `ue_device_profile`／
`ue_device_image`；vendor 或 image 不符時提早拒絕。情境、pre-traffic 與 population
共用這個 controller，沒有跨 vendor fallback。配置與驗證邊界見
[`intents/README.md`](../intents/README.md#formal-freeran-runtime-composition)。


## FreeRAN 原生驗收工具

- scripts/onprem/commission_fru_device_profile.py：核對城市 gNB 與固定 digest 映像來源。
- scripts/onprem/commission_free_ran_profile.py：以封存的原生 SMF census、實際 UE Pod 及量測前後證據建立有期限的 launch profile；PDU ID 取自原生讀回。
- scripts/onprem/free_ran_device_smoke.py：使用封存 job 驗證單 UE、單 PDU 的 reserve／admission／consume、UL/DL、正常停止及兩輪重連。由 start_native_backend.py --free-ran-device-smoke ... --free-ran-device-smoke-sha256 ... 啟動，沿用明確的 mutation／traffic／SMF inventory 啟用設定與 OS 狀態鎖。
- WSL 主機可路由核准的 ClusterIP 時，使用 --native-service-forwards 讀取原生服務，避免長時間測試依賴 kubectl port-forward 串流；開始建立 UE 前須通過原生零狀態與來源可用性檢查。
- 現役 N6 使用 traffic-manager 時，驗收程序的 CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE 必須設定為相同的固定 digest；原生接收端仍需通過所有權及 Pod UID 核對。
- 恢復模式須明確提供同一持有者的封存 reservation／installation；failed-native-zero 模式另外要求兩次完整原生零狀態、已取消 admission、同一 SMF boot、無 UE Pod、資料庫備份及 CAS 稽核。不得以恢復模式啟動新 UE 或註冊新 nonce。

進度及證據見 [FreeRAN V2 live 驗收](../../../test/RESULTS-2026-10-29-free-ran-v2-live.md)。正式父層 rebuild、population commissioning 與 live AI QER／placement／SLA 的驗收另行記錄。
