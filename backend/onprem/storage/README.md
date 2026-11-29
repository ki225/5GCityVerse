# Storage

Storage 持有持久化紀錄與 SQLite 存取。層級例外依 `tools/dependency_baseline.json` 追蹤。執行決策與對外回應格式屬於呼叫端。**入站 HTTP 路由 0 條**；本模組只提供 Python 介面。

## 分層規則

- `core/` 管理 SQLite 連線、交易、codec、schema、主機鎖與固定 SQL。允許的共用依賴是 `core.json_codec`、`core.errors`、`core.journal_sources`。
- `city/`、`intents/`、`journals/`、`rounds/`、`scenario/` 與 `ue/` 使用底層儲存介面。`city/allocation_*.py` 持有城市配置資料。
- 直接 import SQLite 的程式位於 `storage/core/` 與獨立複製到 Pod 的 `storage/journals/callbacks.py`。

### core/

| 檔案 | 職責 |
| --- | --- |
| `core/connection.py` | 儲存層的共用連線入口 `open_db`、`Journal` 基底類別、`journal_census`、`RoundDatabase`、`WriterGate`、`controller_fence`；並匯出 `DatabaseError`、`OperationalError`、`IntegrityError`、`Row`、`SQLITE_BUSY`、`SQLITE_LOCKED`，讓外部不必 import sqlite3。 `table_exists`、`ensure_schema`、`cas_update`。 |
| `core/host_admission.py` | 主機授權政策、寫入鎖、日誌柵欄與準備流程（`HostAdmissionGate`、`JournalPreparationGate`、`host_journal_fence`、`journal_preparation_census` 等）。 |
| `core/codec.py` | 持久化 JSON 與摘要：`dumps`、`loads`、`sha256_text`、`digest`、`key_digest`、`row_dict`。 |
| `core/private_files.py` | 僅限擁有者的檔案驗證、讀取與獨佔寫入（`private_regular`、`private_document`、`write_private`）。 |
| `core/sql.py` | 固定 SQL 識別項基底與執行介面。 |

### core/ 固定 SQL

`core/sql_acceptance.py`（驗收復原資料庫附掛與日誌模式）、`core/sql_intent.py`、`core/sql.py`、`core/sql_runtime.py`：各領域的固定 SQL 列舉。

交易層另以 [population.py](intents/population.py) 處理意圖人口異動，以 [enrollment.py](journals/enrollment.py) 初始化已委任的日誌。

### city/

| 檔案 | 職責 |
| --- | --- |
| `city/demands.py` | 擁有者範圍內的不可變需求版本，草稿、凍結與啟動資料。 城市需求受理紀錄，綁定請求識別碼與冪等鍵。 |
| `city/residents.py` | 居民名冊、bootstrap 綁定、檢查點、居民租約與核對。 |
| `city/topology.py` | 版本化城市拓撲快照與歷史樣本查讀。 |
| `city/allocation_base.py` | 單一 `SCHEMA`，直接建立現行城市配置表。 `AllocationBase`：建構、`connect`、`initialize`、配置修訂、outbox、`read_context`、`capacity_census`，以及薄包 `capacity_journal_census`。 站點額度。 |
| `city/allocation_demand_release.py` | 需求准入、綁定、釋放與其驗證／關閉／提交。 |
| `city/allocation_deployment.py` | 部署認領、調整容量、檢查點與居民替換。 |
| `city/allocation_repository.py` | 批次註冊。 `CityAllocationRepository(AllocationBase, DemandRelease, Deployment, Registration, Grants)`，只做 mixin 組合。 |

### intents/

| 檔案 | 職責 |
| --- | --- |
| `intents/repository.py` | `IntentRepository`：意圖操作、基礎設施啟用、場景附掛、政策所有權、租約；`persist` 在呼叫端交易內保存已授權政策定義。 |
| `intents/applications.py` | `ExecutionRepository`（操作執行紀錄）、`TransitionJournal`。 應用命令、場景執行個體、服務路由、原生流租約與會話重建日誌。 |
| `intents/population.py` | 原生族群增減量、保留憑證、發布鎖與政策繼承狀態。 |

### journals/

`journals/audit.py`（稽核事件與游標）、`journals/calibration.py`（容量校準收據與活動鎖）、`journals/callbacks.py`（回呼動作綁定與收據；stdlib-only）、`journals/history.py`（Agent／QER 證據與 UDR 訂閱讀取）、`journals/native.py`（OAM 參照與 UPF 日誌）、`journals/teardown.py`（卸載、NAS 命令與排空收據）、`journals/audit.py`（量測時序診斷）。

### rounds/

| 檔案 | 職責 |
| --- | --- |
| `rounds/store.py` | `RoundSQL`、`ReceiptSQL` 固定 SQL，回合資料庫初始化與既有庫檢查。 |
| `rounds/state.py` | 由交易資料衍生目前回合狀態、觸發器與維護索引。 |
| `rounds/authority.py` | `ScenarioAuthority`：場景控制權、准入、啟動、派送與控制事件。 |
| `rounds/commands.py` | 即時與已完成回合快照，以及各控制範圍查讀。 `RoundCommands`、`RoundLeases` 與組合根 `RoundServices`。 量測批次、診斷與原生證據發布。 |
| `rounds/receipts.py` | `RoundReceiptSession`：同一交易內的收據檢視與驗證。 |

### scenario/

`scenario/queue.py`（提交與排程）、`scenario/control.py`（城市控制收據與應用交接）、`scenario/withdrawal.py`（派送前撤回、需求撤銷與封存）、`scenario/population.py`（場景族群異動與流量租約／排空固定 SQL）、`scenario/recovery.py`（逾時探測重試、`route_id`、`bind_command_id`、既有工作負載重新附掛）。

### ue/

`ue/records.py`（`execute`、`prepare_path`、`recovery_record`）、`ue/population.py`、`ue/generations.py`、`ue/population.py`。

## 連線與交易

- `core.connection.open_db(path, mode=..., fenced=...)` 與 `Journal`（`read`／`write`／`initialize`）是儲存層的共用連線入口，連線一律關閉。`Journal` 子類保留的 `connect()` 只是 `self.write(begin=None, ...)` 的薄包。
- `fenced` 預設為受 host fence 的行為，但每個 repo 的建構子顯式指定自己既有的行為：受柵欄者為 applications、service routes、city allocation、generations、intents、residents、`UpfJournal`；未受柵欄者為 audit、city demands、city intents、teardown、topology、OAM 參照、measurement timings 與 policy。是否讓未受柵欄者加入 fence 屬行為變更，尚未裁定。
- CAS 更新（`UPDATE ... WHERE id=? AND revision=?`）的共用實作是 `core.schema.cas_update`，以識別碼及 revision 約束寫入。

## codec 旗標規則

[core/codec.py](core/codec.py) 提供共用的 JSON 編解碼及摘要。寫入需保持該紀錄既有的排序、分隔符號、ASCII 與嚴格解析設定，確保既有收據可重讀及比對。

## callbacks.py 限制

`journals/callbacks.py` 會被 `operations/deployment/policy_callback.py` 灌進 pod（ConfigMap key `onprem__storage__journals__callbacks.py`），因此只能 import 標準函式庫。這是 `import sqlite3` 規則的例外之一。

## Host admission 快取

`HostAdmissionGate` 以 `lstat` 簽章（dev、ino、mtime_ns、ctime_ns、size）快取政策驗證結果，簽章涵蓋 policy 檔、lock 檔與每個 journal 及其 marker；任何一項變動（含換成 symlink、marker 被刪）下次呼叫即完整重驗。`host_admission_gate(journal_path)` 的 marker 文件同樣以簽章快取。鎖語義與 15 秒逾時不變，fork 後重置鎖與快取。限度：同 inode、同 size、同 mtime tick 的就地改寫無法偵測。
