# Delta for On-Prem UE Orchestration

## Purpose

定義使用者可分別設定四個 slice 的 UE 數量，以及後端如何以 generation、唯一 SUPI 與精確 UERANSIM shard 將 0 至 1000 UE 收斂成真實連線。

## ADDED Requirements

### Requirement: 四 slice UE 數量契約

On-prem API SHALL 接受 eMBB、URLLC、mMTC、V2X 四個非負整數，各欄位不得大於 1000，且四者總和 MUST 不大於 1000。

#### Scenario: 接受邊界值

- **WHEN** 請求為 eMBB 1000 且其他 slice 為零
- **THEN** API SHALL 接受請求並建立新的 generation

#### Scenario: 拒絕總和超限

- **WHEN** 四個 slice 的數量總和為 1001
- **THEN** API SHALL 拒絕請求
- **AND** 不得改變目前有效 generation

#### Scenario: 全部縮放為零

- **WHEN** 四個 slice 都設定為零
- **THEN** orchestrator SHALL 移除所有 UE workload 並收斂到零個 registration 與 PDU Session
- **AND** gNB workload可保持就緒

### Requirement: 精確 shard 與唯一 SUPI allocation

Orchestrator SHALL 以每個 shard 最多 250 UE 建立精確要求數量，最後一個 shard MUST 使用實際餘數，且有效 generation 內所有 SUPI MUST 互不重複。

#### Scenario: 建立 637 個 UE

- **WHEN** 某 slice 要求 637 UE
- **THEN** orchestrator SHALL 建立能表示 `250 + 250 + 137` 的 UE workload
- **AND** SHALL 分配 637 個唯一 SUPI

#### Scenario: 跨 slice 分配

- **WHEN** eMBB、URLLC、mMTC、V2X 分別要求 400、200、300、100
- **THEN** SHALL 分配總計 1000 個互不重複的 SUPI
- **AND** 每個 SUPI SHALL 只屬於一個 slice

### Requirement: Generation 冪等收斂

每次有效目標變更 SHALL 建立單調遞增 generation，重複提交相同 generation 或相同目標不得重複建立 UE，同一時間 MUST 只有一個 generation 執行收斂。

#### Scenario: 重複提交相同目標

- **GIVEN** 目前 generation 已針對某組數量收斂
- **WHEN** 使用者再次提交相同數量
- **THEN** 系統 SHALL 回傳目前 generation 並保持相同實際 UE 集合
- **AND** 不得增加核心網 UE 總數

#### Scenario: 新要求取代進行中要求

- **GIVEN** generation A 尚在 registering
- **WHEN** 使用者提交不同目標形成 generation B
- **THEN** A SHALL 被取消或完成安全清理
- **AND** B SHALL 成為唯一可達到 established 的 generation

### Requirement: 協定就緒後才啟動 UE

Orchestrator MUST 在對應 gNB 已與 AMF 建立 NGAP association 且 slice runtime ready 後，才啟動該 slice 的 UE shard。

#### Scenario: gNB 尚未就緒

- **WHEN** 某 slice gNB 未建立 NGAP association
- **THEN** 該 slice generation SHALL 停留在 starting 或失敗
- **AND** UE shard SHALL 不得啟動

### Requirement: 狀態可從 runtime 重建

Backend restart 後 SHALL 從 Kubernetes workload、SUPI allocation 與核心網證據重建 generation 狀態，不得以重設為零或沿用 process memory 取代觀測。

#### Scenario: Backend 在註冊期間重啟

- **GIVEN** 部分 UE 已註冊且 backend process 重啟
- **WHEN** backend 恢復服務
- **THEN** 系統 SHALL 找回有效 generation 與實際計數
- **AND** 不得重複配置已使用的 SUPI
