# LangGraph 三 Agent regression

日期：2026-10-16（Asia/Taipei）。**離線驗收通過；尚未執行新 graph 的 live E2E。**

## 執行結果

執行：

```text
python test/ai100_regression.py --output .tmp/langgraph-regression-20261016
cd frontend
node node_modules/typescript/bin/tsc --noEmit
```

| 項目 | 結果 | 證據 |
| --- | --- | --- |
| Windows backend | 1,025 passed | [backend.log](../.tmp/langgraph-regression-20261016/backend.log) |
| WSL Ubuntu Linux 原生腳本 | 17 passed | [native-bash.log](../.tmp/langgraph-regression-20261016/native-bash.log) |
| Frontend | 217 passed、1 skipped | [frontend.log](../.tmp/langgraph-regression-20261016/frontend.log) |
| TypeScript | exit 0 | `tsc --noEmit`，無型別錯誤 |
| Regression runner | passed | [summary.json](../.tmp/langgraph-regression-20261016/summary.json) |

合計 **1,259 passed、1 skipped**。skip 為既有前端測試，未以跳過方式處理本次新增失敗。

首次完整 runner 為 backend 1,024 passed；最後補強後測比較工具後，已重跑 runner 的整份 `BACKEND` 清單，結果為上表 1,025 passed。最後另驗證 Responses 多輪 reasoning／function context 回傳，該單項測試亦通過。

## 本次新增覆蓋

新增 54 個 backend tests，位於 `test_langgraph_agents.py` 與 `test_planner_observation_tools.py`；前端新增 11 個進度資料測試。既有 scenario API integration fixture 已改用三角色 tool-calling model。

- 實際編譯並執行 LangGraph StateGraph；以 fake LLM transport 決定工具，不呼叫真實 OpenAI。
- Planner、Executor、Validator 三個模型角色依階段取得工具，保留各自 knowledge。hold 不多做政策寫入。
- 1／15／99／100 UE、混合 slice、背景＋事件、singleton `no_holdout`；模型看到的需求人數與本輪一致。
- 未暴露工具、角色／階段偽造、額外 SUPI／round 參數、多筆寫入整批拒絕。
- 實驗組／保留組效果、跨 cycle 保留政策不重複寫入、無效果還原、原生 session 不一致不記成功。
- 六個 LLM 階段失敗、取消、缺少後測、情境時間耗盡、cycle 預算及 cleanup 失敗。
- 使用真正 `GroupQerAdapter` 與 SQLite journal，模擬原生寫入成功但 graph receipt 尚未保存：重試核對 journal／原生 QER，不重發政策。
- 已完成 graph 的 checkpoint replay、設定變更拒絕、跨 round artifact 隔離、memory 同內容重入／內容衝突拒絕、相似 round lessons 檢索。
- checkpoint／memory／模型輸入沒有 SUPI；精確 UE 證據只存在私有 evidence DB。audit 不保存 prompts／原始 transport 例外。
- 22 項 Planner 觀測工具；K8s Ready 與 NF 業務健康分開、multi-instance、OOM／restart、metrics 單位與原始時間、快取不續時、partial／stale／not_configured。
- slice counts scope、原生 QER 摘要缺口、同 epoch trends、查詢上限、未知／注入目標、日誌分類不洩漏原文、查詢無主動 probe。
- API／前端 AI 進度不修改 ledger sequence 或 native observedAt；相同 sequence 只更新獨立進度，跨 round 或非法 metadata 拒絕。

## 驗收界線

本次未啟動或重載 backend，未建立 UE／Pod／政策，未更新或重啟 WSL，未呼叫 live OpenAI。Linux 部分為既有離線原生腳本測試。

尚不能宣稱新 graph 已在 100 UE live 環境套用政策、完成後測或取得 QoS 改善。NRF／SBI instrumentation、packet-path reader 等未配置來源，以及舊環境 QER 耗時問題仍按 [實作說明](../docs/onprem/langgraph-agent-implementation.md) 明示。
