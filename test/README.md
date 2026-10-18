# Test

日常 regression 只驗證 backend API：

```sh
python test/api_regression.py --output .tmp/api-regression-new
```

`--output` 必須是新的目錄。測試使用暫存 store 與外部 adapter 替身，不啟動 K8s、流量或付費模型。`ai100_regression.py` 是同一入口的相容包裝。

| 位置 | 用途 |
| --- | --- |
| `api/` | 主 API、callback、runtime guard 與真實 coordinator／ledger 的 HTTP regression。 |
| `subsystems/onprem/` | 從正式 backend 移出的現用 subsystem 測試／fixture，只按需個別執行。 |
| `ai100_live_e2e.py` | 連續單一／混合 slice 的 live 驗收工具；需明示 `--execute`，結果見個別 live 報告。 |
| `traffic_manager_smoke.py`、`traffic_manager_k8s_smoke.py` | 常駐 manager 的獨立 smoke 工具。 |
| 其他 `test_*.py` | 既有功能與驗收工具測試，不在日常 API runner 範圍。 |

舊 N5／oracle／commissioning／事故案例位於 `archive/legacy/tests/`。歷史 live 時序已保留於 [歷史紀錄](../archive/legacy/tests/LIVE_TEST_HISTORY.md)，當時的 PID／generation 不能當作目前即時狀態。

API regression 通過不代表 50／100 UE live AI／QER 閉環通過。後端模組與完整 API 清單見 [On-prem README](../backend/onprem/README.md)。

## AUSF NRF HTTP API regression

`api/ausf_nrf_discovery_test.go` 是 free5GC AUSF v1.4.3 的 NRF API 測試，
不屬於 Python pytest runner。複製到相同版本 AUSF source 的
`internal/sbi/consumer/nrf_discovery_api_test.go` 後，從該 source 執行：

```sh
go test ./internal/sbi/consumer -run '^TestAUSFDiscoveryAPIContract$' -count=1 -v
```

測試使用本機 HTTP server，驗證 NRF GET 的連線故障恢復、最多三次嘗試，
以及 401／503 實際回應不重試。不呼叫付費模型或 live 5GC。
