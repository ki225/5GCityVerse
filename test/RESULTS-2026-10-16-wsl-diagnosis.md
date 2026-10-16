# 2026-10-16 WSL／100 UE 失敗排查

## 結論

**目前沒有證明 WSL 本身故障。已定位到接收端啟動尖峰、CPU 配額限流及控制命令逾時。**
另外確認並修正了一個 PFCP 啟動檢查問題：有完整容器啟動日誌時，仍先要求日誌每
15 秒出現一次；安靜的時間區間會使 backend 拒絕啟動。修正後以完整啟動交換與目前
Pod epoch 證明四個 UPF 關聯，backend 已恢復，未重啟／更新 WSL 或重啟 NF。

**AI live E2E 仍未通過。** 兩輪都完成 100 UE 連線，在基準流量啟動階段失敗；
三個 LLM Agent 尚未開始，兩輪 QER actions／receipts 均為 0，沒有 graph checkpoint。

## 實際重現

| 案例 | 結果 |
| --- | --- |
| gen76，`7ba984d4-0944-4527-94c3-0d51b794b4f6` | UI HTTP 202；100 註冊／PDU／連通並完成穩定檢查。五個 shard 身分查詢全部完成；五組 server start exec 逾時。首次 cancel 失敗，既有 exact-token recovery 完成後 cleanup verified。 |
| 中間重載 | PFCP 啟動檢查因 retained-log gap 拒絕啟動，UI 腳本遇到連線拒絕。沒有產生新 round／UE。修正並驗證後恢復 backend。 |
| gen78，`e9e2416c-8f92-4677-9ba6-41a8bce9450f` | 同一 100 UE 案例，仍全部連線；socket 掃描優化後，三組 server start 仍在 10.016／10.026／10.043 秒逾時，設定期限為 10 秒。cleanup 最終 verified。 |

兩次需求均為 eMBB／concert、100 traffic UE；沒有完成其他 slice 與混合序列。
前後逾時數量不同不能單獨當作效能通過證據，兩次 E2E 結果都為 failed。

## 證據與判讀

### 容器 CPU 配額／啟動尖峰

- Receiver traffic container：4 核 CPU limit、2 GiB memory limit；主機為 18 logical CPU。
- 100 UE 的雙向案例編成 5 shard，每組 40 個 server job，在同一接收容器集中啟動
  200 個 iperf3 server，等待全部 listener 準備好後才確認 start。
- 真實 cgroup v1 取樣：`cpu.cfs_quota_us=400000`、`cpu.cfs_period_us=100000`。
  啟動時 `nr_throttled` 從 71 增至 125；`throttled_time` 從 20,106,439,900 增至
  33,453,316,300 ns，增加約 13.35 秒。這是累計限流量，不是單一命令延遲的精確值。
- 新增紀錄確認 server start 的例外為 `TimeoutExpired`，不是只靠 UI 的通用錯誤推論。
- 接收容器未在測試期間重啟；原本 restart count 的最後重啟時間早於測試約一小時。
- 保留的 worker 檔案顯示遠端曾建立 listening／process，部分確認晚於控制命令期限。
  因此不可把本機 exec 逾時當成遠端一定沒啟動，也不可直接重送 start。

這些證據支持啟動尖峰／容器限流為明確瓶頸，尚不能宣稱它是所有歷史失敗的唯一原因。

### WSL 基本狀態與唯讀對照

- WSL 2.3.24、kernel 5.15.153.1、mirrored networking；本次未變更設定。
- 主機仍有約 7 GiB 可用記憶體，無 swap；C／D 槽均有剩餘空間，未觀測到本次 OOM。
- 24 次身分查詢，包含串行、四路並行及同時讀 native／PCF，均為約 0.36–0.81 秒。
- 獨立拆分測量：容器內 identity 程式約 3–4 ms，完整 K8s 往返約 0.55 秒。
- 無負載及基準啟動期間的 host TCP／UDP bind 樣本約 4–26 ms，本次沒有重現之前的數秒 bind 延遲。
- PCF 在兩次 UI admission 都通過；兩次唯讀 overlap 測量約 2.46／2.59 秒，核對 100 個已知
  SM policy bindings 不存在。歷史間歇 PCF 失敗未被根治或完整重現，已補階段／類型／耗時紀錄。

這些取樣不能代替 100 UE 負載下的長期穩定性驗證，也不能證明 WSL 所有操作都無延遲。

## 已修正

1. **安全診斷**：identity／detached control／PCF 加入固定階段、例外類型、耗時與期限；
   PCF baseline 區分來源 unavailable 與 freshness 等條件。紀錄不含例外原文、命令、
   原始 HTTP body、SUPI、manifest 或 API key。
2. **Socket 掃描**：40 個 port／inode 逐一掃描改為每張表一次。實際已關閉的 owned shard
   對照：readiness 約 0.164→0.003 秒，absence 約 0.124→0.003 秒。
   每個預期 port 仍須有且只有一個 TCP listener；存活 inode、缺表、壞 header 都阻擋清理。
   此優化沒有單獨解決全部啟動逾時。
3. **PFCP 啟動證據**：優先讀完整 current-container startup logs 並核對真實 Accepted／New node；
   啟動歷史已輪替時仍走既有嚴格 fallback。UID／restart／epoch 改變、release invalidation、
   log rotation 與缺少證據仍拒絕。四個 UPF 已在真實環境重新驗證，沒有直接跳過檢查。
4. 修正既有 Linux regression 的時序假設：seal 可先於 supervisor 的重複檔案清理完成；
   測試等待可觀測的清理完成，`collect` 本身保持唯讀。

## 驗證

| 測試 | 結果 |
| --- | --- |
| Round batch／PCF | 304 passed |
| Round runtime／native release | 144 passed |
| Linux detached worker，全生命週期及新增 socket 判斷 | 30 passed |
| PFCP 啟動 log coverage／launcher／preflight | 43 passed、1 skipped、3 subtests passed |

新 PFCP regression 已加入 `test/ai100_regression.py`。
本次未重跑沒有修改的 frontend 測試；以上均不等於 AI live 通過。

## 最後清理

- gen76／gen78 均 completed／failed、cleanup verified；各自五個 traffic action 清理已核對。
- gen78 的保留 fleet 已另外送出零需求為 gen79；原生 collector 讀回 0 UE／殘留 context，
  SMF complete inventory 可用，沒有 managed UE Pod，23／23 基礎 Pod Ready，四個 RAN peers connected。
- 歷史 fleet-preserved 收據沒有改寫成 UE Pod 已消失；fleet 釋放以 gen79 的新證據表示。
- 兩輪未進入 AI，沒有新 QER 政策或模型效果可驗收。

## 待確認的下一項修正

[接收端啟動排程提案](../docs/onprem/receiver-startup-scheduling-proposal.md)：同一 receiver Pod
依序準備，各 Pod 可並行；所有 flow 仍透過共同 release epoch 同時量測，不提高 CPU 或放寬期限。
這項排程變更尚未實作；`brainstorming` 技能要求先確認設計，已提交使用者選擇。

本機私有證據：`.tmp/wsl-diagnosis-20261016/`，包含兩次 UI／API／K8s 序列、
`control-failures.txt`、`cpu-watch.json`、socket／PCF 對照、worker 檔案時間、四 UPF 的
`pfcp-proof.json`、`final-state.json`。PFCP proof 另存 root-private
`/var/lib/cityverse/diagnostics-20261016/pfcp-proof.json`；不提交原始 UE／worker 資料。
