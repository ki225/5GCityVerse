# Delta for On-Prem Subscriber Pool

## Purpose

定義可重複建立與持久保存的 1000 筆模擬 subscriber，使每個同時連線 UE 都有唯一核心網身分、正確認證資料及四個 slice 的使用權限。

## ADDED Requirements

### Requirement: 建立 1000 筆唯一 subscriber

Provisioning SHALL 建立恰好 1000 筆可供模擬使用的 subscriber，每筆 MUST 有唯一 SUPI，且同一時間不得將一個 SUPI 分配給多個 UE。

#### Scenario: 初次建立 pool

- **WHEN** 在空白 subscriber database 執行 provisioning
- **THEN** 系統 SHALL 建立 1000 筆 subscriber
- **AND** 以 SUPI 去重後的數量 SHALL 仍為 1000

### Requirement: Subscriber 支援四個 slice

每筆 pool subscriber SHALL 具有使用 eMBB、URLLC、mMTC、V2X 四個 S-NSSAI 的訂閱資料，使 orchestrator 可在不同 generation 將該 SUPI 配置到任一 slice。

#### Scenario: 在不同 generation 改變 slice

- **GIVEN** 某 SUPI 已在上一個 generation 使用 eMBB 並完成釋放
- **WHEN** 新 generation 將該 SUPI 配置給 V2X
- **THEN** 該 SUPI SHALL 能建立 V2X PDU Session

### Requirement: Provisioning 冪等且修正 drift

Provisioning MUST 以 SUPI 作為冪等識別，重複執行不得增加 subscriber 數量，並 SHALL 將受管理欄位修正成規格值。

#### Scenario: 重複執行 provisioning

- **GIVEN** pool 已正確建立
- **WHEN** provisioning 再執行兩次
- **THEN** subscriber 總數與 SUPI 集合 SHALL 不變

#### Scenario: 修正受管理欄位

- **GIVEN** 一筆 pool subscriber 的 slice 訂閱發生 drift
- **WHEN** provisioning 再次執行
- **THEN** 該 subscriber SHALL 恢復四 slice 訂閱
- **AND** SUPI SHALL 保持不變

### Requirement: 認證材料不外洩

Subscriber 認證材料 MUST 儲存在 Kubernetes Secret 或等價受保護來源，且 SHALL 不出現在前端回應、一般狀態 API、ConfigMap 或非診斷 log。

#### Scenario: 查詢 UE 狀態

- **WHEN** 使用者或前端查詢 generation 與 UE 證據
- **THEN** 回應 SHALL 可包含 SUPI 的遮罩或允許的識別值
- **AND** 回應 MUST NOT 包含 K、OP、OPc 或其他認證 secret
