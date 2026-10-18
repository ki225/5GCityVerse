# Scenarios

這裡只保留情境本身的三項責任：**接收需求、協調執行、呈現狀態**。

| 檔案 | 職責 |
| --- | --- |
| `contracts.py` | 情境／slice 對應、需求驗證、分配與 round 狀態定義。公開需求僅允許 `ai`、1–100 UE；內部 journal envelope 保留歷史資料的讀取相容性。 |
| `coordinator.py` | 單一 round 的啟動、取消、恢復、量測、adaptive AI 呼叫、結果與清理協調。 |
| `presentation.py` | 前端 full／summary 所需的狀態投影及流量參與人數，不執行網路操作。 |

```text
API → ScenarioService → Coordinator
                         ├─ storage.RoundLedger：持久化、冪等、衝突與恢復狀態
                         ├─ runtime.NativeRoundResources：UE／Pod／原生證據
                         ├─ traffic：流量規劃、批次執行與量測
                         └─ agents：Planner／Executor／Validator
```

## 搬到其他模組的功能

| 新位置 | 用途 |
| --- | --- |
| `storage/rounds.py` | 正式 round repository、批次結果發布、維護標記與交易鎖。 |
| `runtime/round_resources.py`、`runtime/errors.py` | 原生資源 adapter、視窗與擁有權檢查、共用錯誤。 |
| `traffic/planning.py`、`traffic/workload.py` | 流量／SUPI 分組規劃，以及寫入 journal 的 workload metadata。 |
| `traffic/batch.py` | 批次準備、共同開始、收集與清理。 |
| `traffic/protocol.py`、`traffic/worker.py` | 真實流量工作契約、worker shell 協定及量測驗證。 |
| `traffic/transports/` | Pod manager HTTP 與 CRI read／release／postflight adapter，保留各階段限制。 |
| `traffic/tuning.py` | 執行前核對 socket 設定與保存在 reservation 的 tuning。 |
| `capacity/` | 校準 admission、收據與 verified grant。搬移沒有新增容量門檻，也沒有執行容量測試。 |
| `evidence/throughput.py` | 離線 throughput A/B 證據判讀。 |

## 歷史程式

`archive/legacy/scenarios/` 收納：

- 舊固定 commissioning 的 reducer／producer／journal。
- gen13／17／34 等事故專用 ledger 方法。
- 舊 N5／static／500 UE frozen-oracle 政策執行分支。

維運相容入口保留，正式 1–100 UE AI 決策仍走 adaptive runtime。既有 journal、Pod／UE 身分檢查、時限、流量 worker 協定及清理證據未因搬移而放寬。

日常驗證只執行 API regression：

```sh
python test/api_regression.py --output .tmp/scenario-api-regression-new
```

API suite 包含真實 coordinator／ledger 搭配外部 adapter 替身的連續情境與失敗清理測試。這不是 live UE、LLM 或 QER 效果證明；本次沒有重載 live backend。
