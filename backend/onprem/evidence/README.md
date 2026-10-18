# Evidence

現用的唯讀原生觀測、身分對齊與證據判讀。

| 模組 | 職責 |
| --- | --- |
| `collector.py` | `NativeCollector`、subscriber inventory 與 AMF／SMF／UPF／RAN 觀測組裝。 |
| `daily_native_observation.py` | 跨來源一致的每日觀測，遮蔽 UE 身分。 |
| `free_ran_probe.py`、`free_ran_read_transport.py`、`probe.py` | FRU／舊 runtime 的 TUN probe 與唯讀傳輸。 |
| `kubernetes_pod_read.py` | 綁定 Pod 身分的 Kubernetes 唯讀 adapter。 |
| `ran_http.py` | `RanEvidenceClient`，共用有時間／回應大小上限的 Pod HTTP 讀取；用於 RAN 觀測及清理前的 gNB UE context 核對。 |
| `ambr.py` | 原生 AMF UE-AMBR 解碼與身分／時效檢查。 |
| `batch_receipts.py` | 流量收據的引用、摘要與控制資料一致性。 |
| `scenario_receipts.py` | Backend 與瀏覽器驗收工具共用的原生結果／release 收據純驗證；正式服務不匯入測試腳本。 |
| `ownership.py` | 通用唯讀 round／policy ownership reader。 |
| `network_telemetry.py`、`throughput.py` | Kernel／socket／網卡遙測解析，以及 throughput A/B 判讀。 |

會執行命令、輸出 artifact 的診斷／驗收入口位於 `operations/diagnostics/`、`operations/validation/`。固定 commissioning／capture 工具位於 `archive/legacy/evidence/`。觀測不可用必須保留 unavailable，不能用 catalog 或歷史值填成即時成功。
