# Delta for On-Prem Runtime Migration

## Purpose

定義從舊 kind／patched-chart／代表 UE runtime 遷移到 kubeadm 官方 Helm runtime 的安全順序、驗收閘門、清理條件與雲端隔離要求。

## ADDED Requirements

### Requirement: 雲端 runtime 保持隔離

遷移 SHALL 只改變 on-prem runtime，EKS、雲端 adapter、雲端 deployment assets 與既有雲端 API 行為 MUST 保持不變。

#### Scenario: 執行 on-prem migration

- **WHEN** 新 on-prem runtime 完成切換
- **THEN** EKS regression suite SHALL 維持切換前基線
- **AND** on-prem 安裝或清理流程不得修改雲端資源

### Requirement: 切換前保存可 rollback 狀態

遷移 MUST 在停止舊 runtime 前保存 MongoDB、Helm values、rendered manifests、映像 digest、kubeconfig/context 識別與 backend runtime selector，並 SHALL 驗證備份可讀取。

#### Scenario: 備份不完整

- **WHEN** 任一必要 rollback artifact 缺失或不可讀
- **THEN** 遷移 SHALL 在停止舊 runtime 前失敗

### Requirement: 避免新舊資料面衝突

遷移 SHALL 在啟動使用相同 N2/N3/N4/N6 位址或路由的新 workload 前，停止會衝突的舊 UERANSIM 與 UPF workload。

#### Scenario: 偵測位址仍被使用

- **WHEN** pre-cutover 檢查發現舊 workload 或介面仍持有新 runtime 所需位址
- **THEN** 新 UPF 或 gNB SHALL 不得啟動
- **AND** 遷移 SHALL 列出衝突資源

### Requirement: 階段性容量驗收

遷移 SHALL 依序通過 1、10、100、500、1000 UE gate，每個 gate MUST 滿足該數量的 registration、PDU Session、UPF tunnel、唯一 PDU IP、逐 UE traffic 與 60 秒穩定窗口。

#### Scenario: 500 UE gate 失敗

- **WHEN** 500 UE gate 未達成完整成功條件
- **THEN** 1000 UE gate 與 backend 切換 SHALL 不得執行
- **AND** 診斷 artifact SHALL 保留失敗 UE 與證據缺口

### Requirement: 驗收後才移除舊 runtime

Kind 設定、local registry 假設、chart patch pipeline、代表 UE、log 乘數及 backend 合成流量路徑 MUST 只在 1000 UE gate 與 UI-to-N6 end-to-end 驗收通過後移除。

#### Scenario: 新 runtime 尚未完整驗收

- **WHEN** 任一必要 gate 尚未通過
- **THEN** rollback 所需的舊 runtime artifact SHALL 保持可用
- **AND** 清理任務 SHALL 不得執行

### Requirement: 可執行 rollback

在舊 runtime 清理前，操作人員 SHALL 能停止新 workload、還原資料與舊 manifests、恢復 backend selector，且 rollback 演練結果 MUST 被保存。

#### Scenario: 切換後驗證失敗

- **WHEN** 新 backend selector 啟用後發生阻斷性錯誤
- **THEN** rollback SHALL 恢復切換前 runtime
- **AND** 恢復後的健康檢查與至少一個舊路徑 smoke test SHALL 通過
