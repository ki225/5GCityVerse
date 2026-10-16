# 2026-10-16 新架構 100 UE live E2E

後續更新：[WSL／流量啟動排查](RESULTS-2026-10-16-wsl-diagnosis.md)。後續 gen76／gen78
仍在 AI 前失敗，已定位接收端 CPU 限流／啟動逾時；最後歸零為 gen79。下文保留初次驗收紀錄。

## 結論

**未通過。** 已實際從前端送出 AI／100 UE 請求。gen74 曾觀測到 100 個 UE 全部完成
註冊、PDU session 和 ICMP 連通性檢查，並進入基準量測；隨後 detached worker 身分查詢
失敗，量測結果為 0 筆，未執行 LangGraph Agent。

不能宣稱 Planner／Executor／Validator 的真實模型工具呼叫、QER 安裝、效果比較、還原
或 memory 閉環已通過。四種單一 slice 加混合需求的連續序列亦未完成。

使用未認證容量的 AI trial：`verifiedMaxUes=0`、`admissionMaxUes=100`。
沒有以 verified=1 啟動，沒有測五輪容量收據，未更新或重啟 WSL。

## 實際執行

日期採台北時間；原始 JSON 的 UTC 時間落在 2026-10-15 晚間。

| 嘗試 | 結果 |
| --- | --- |
| `round-sequence`／gen72 | UI HTTP 202；100 註冊、99 PDU／連通。UE 日誌有一個 PDU accept 逾時；PCF→UDR 的 AM policy 資料 HTTP/2 建連失敗，後續 SM policy 回覆 `POLICY_CONTEXT_DENIED`。沒有進入 AI。 |
| `round-sequence-rerun` | UI HTTP 503；`release.proof_expired`。未建立新 round 或 UE generation。 |
| `round-sequence-v3`／gen74 | UI HTTP 202；100 註冊、100 PDU、100 連通；進入 `measuring_baseline` 後因 `Detached identity probe failed` 結束。outcome failed、cleanup verified、量測 0 筆。 |
| `round-sequence-v4` | UI HTTP 503；`release.pcf_observation_unavailable`。未建立新 round 或 UE generation。之後獨立 PCF 讀取成功，不代表同一前端流程已通過。 |

gen72 round：`ea0c710f-d937-46c5-ab06-02191f6f85e4`。
gen74 round：`bc2cdbe5-e67b-4e6d-93e1-88b78f48faa2`。

每個序列從 eMBB／concert 開始；URLLC、V2X、mMTC、混合各 25 UE 在這次新架構
序列中仍未執行。先前舊迴圈的 live 紀錄不列入本次證據。

私有 QER journal 唯讀核對：兩個 round 的 QER actions／receipts 均為 0；新 graph 的
evidence／checkpoint DB 尚未建立。OpenAI 模型資訊 GET 回覆 HTTP 200，僅證明憑證及
模型資訊可存取，不能代替三個 Agent 的推論證據。

## 修正與驗證

1. E2E verifier 新增 `--require-langgraph`，核對同輪真實模型 response、各角色終結工具、
   checkpoint、outcome、QER receipts；原有效果與還原檢查保留。
2. 原生 QER reader 接上既有四個 loopback UPF relay，避開不可用的 K8s Service proxy。
   保留 epoch、SEID、PDR／QER、時效檢查；不把 SMF token 傳給 UPF。
3. 資源基準的原生、PCF、RAN、政策、流量觀測並行，保留原始時間、15 秒 freshness、
   generation fence；失敗也等待所有觀測結束。
4. NativeCollector 的 RAN 與 TUN 探測並行。舊流程一次診斷耗時 12.377 秒並逾時；
   修改後獨立實測收集 100 UE 為 7.962 秒。**12 秒期限未改；完整 E2E 尚未通過。**
5. 明確的零 UE stop intent 支援 fresh、擁有權完整吻合的 registering、establishing_pdu、
   verifying_traffic fleet；仍須正常 retirement 和原生觀測確認釋放。

| 測試 | 結果 |
| --- | --- |
| 完整 Windows backend regression | 1062 passed |
| 完整 WSL shell／process／namespace regression | 17 passed |
| 完整 frontend regression | 217 passed、1 skipped |
| 額外 UE／collector focused tests | 160 passed；新增並行測試連同 collector suites 為 42 passed |

完整入口 `test/ai100_regression.py`，輸出在本機
`.tmp/langgraph-live-20261016/regression-final/`。離線通過不等於 live 通過。

## 清理

- gen72 完成取消及 round 清理。零需求後的一筆 AMF／gNB orphan，在核對精確 SUPI、
  零 SMF／UPF 狀態、無 UE Pod 後，以 UID precondition、正常 grace period 重建 AMF 和
  相關 gNB。其餘三個未重連的 gNB 在確認 contexts 為空後正常重建。未強制刪除或清空 namespace。
- gen74 completed／failed、round cleanup verified。保留 fleet 另提交零需求為 gen75，
  已觀測到 stopped、requested／registered／PDU／traffic 均為 0、errors 為空。
- 最終 23／23 基礎 Pod Ready，無 managed UE Pod，四個 RAN peers connected。
- 獨立 release-only collector 讀回 0 個 native UE／殘留 context，SMF complete inventory 可用。
- 沒有活躍 round，沒有這兩輪安裝的 QER。歷史 fleet-preserved 收據未改寫成 Pods 已消失；
  fleet 歸零證據另存。

## 尚待解決

1. **Detached 身分查詢**：live 的 K8s exec 失敗；此查詢固定上限為 2 秒，這次未放寬。
   收據只保留通用錯誤，尚不能區分逾時、命令非零退出或 Kubernetes transport 錯誤。
   無負載兩次獨立查詢為 0.398／0.576 秒，不能證明負載下已修好。
2. **PCF 基準觀測間歇不可用**：最後 UI 被拒絕，隨後獨立查詢在 4.423 秒內成功核對
   100 AM／100 已知 SM bindings 均不存在。仍需改善診斷及穩定性，再從 UI 驗收。
3. **PCF→UDR／AM policy**：gen72 的 HTTP/2／關聯失敗未修改；gen74 沒重現不代表根治。
4. 通過基準量測後，才可驗收三個 LLM Agent、原生 QER 安裝／讀回、前後效果、還原、
   memory，並完成其餘單一 slice 和混合序列。

原始紀錄：本機 `.tmp/langgraph-live-20261016/`，含 browser 截圖／trace、各次 summary、
API／K8s／5GC snapshots、collector／PCF／identity 耗時、final-round／final-ue／final-pods、
final-native-zero、final-agent-evidence。含精確 UE 身分的私有資料不提交到 Git。
