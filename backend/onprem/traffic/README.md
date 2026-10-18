# Traffic

流量控制與量測 adapter；情境生命週期由 `scenarios/coordinator.py` 管理，原生資源由 `runtime/round_resources.py` 提供。

| 檔案／目錄 | 職責 |
| --- | --- |
| `planning.py` | 根據需求與每 UE workload 產生流量／shard 計畫。 |
| `workload.py` | 綁定量測、正常／限速驗收需求與實際 offered load。 |
| `protocol.py` | 不可變 reservation、身分／deadline、量測收據及 worker 協定。 |
| `batch.py` | `NativeRoundBatch`：並行準備、共同開始、結果收集與清理。 |
| `worker.py` | iperf3 的 Pod 內執行協定及程式；常駐 Go manager 會使用對應 scripts。 |
| `capability.py` | 原生 iperf 能力、sender／receiver 視窗及摘要驗證。 |
| `tuning.py` | 可配置 socket／offload 執行設定與主機讀回檢查。 |
| `transports/` | 常駐 manager、CRI read／release／postflight 的控制傳輸 adapter。 |

本次未改動 worker 的程式字串與流量參數。`traffic_manager/scripts/` 是 Go embed 的建置輸入，仍需保留。歷史固定 commissioning 僅在明確的相容 profile 分支延遲載入。

Manager HTTP 連線持續重用；client 在閒置 60 秒後，於下一筆請求送出前重建連線，避免重用已被 server 的 120 秒 idle timeout 關閉的 socket。傳送後的連線失敗仍不自動重送，維持寫入結果不明時的保護。此行為由 `test/api/test_traffic_manager_connection_api.py` 的真實 HTTP socket 案例驗證。
