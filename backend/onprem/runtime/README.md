# Runtime

這裡只放目前原生執行路徑需要的程式。

| 檔案 | 職責 |
| --- | --- |
| `ue.py` | UE intent／SQLite store、證據驗證、controller 與 reconcile 生命週期。 |
| `kubeadm.py` | 具有目標與擁有權檢查的 Kubernetes UE driver。 |
| `free_ran_ue.py` | FRU Pod manifest 與 driver。 |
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
