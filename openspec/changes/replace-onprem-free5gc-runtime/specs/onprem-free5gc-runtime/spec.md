# Delta for On-Prem free5GC Runtime

## Purpose

定義以官方 Helm dependency 建立的 on-prem free5GC 核心網，以及 eMBB、URLLC、mMTC、V2X 四個 slice 對應獨立 UPF 與資料網路的可觀測行為。

## ADDED Requirements

### Requirement: 使用鎖定且未修改的官方 chart

On-prem runtime SHALL 使用固定版本與不可變來源的官方 `free5gc/free5gc-helm` dependency，並 MUST 在不修改 dependency template 的情況下產生可重現的 manifests。

#### Scenario: 重複產生 manifests

- **GIVEN** 相同 dependency lock、values 與專案 manifests
- **WHEN** 在兩個乾淨工作目錄產生部署內容
- **THEN** 產物 checksum SHALL 相同

#### Scenario: 偵測上游 template 被修改

- **WHEN** install pipeline 或本地流程修改鎖定 dependency 的 template
- **THEN** 驗證 SHALL 失敗
- **AND** 安裝 SHALL 不得繼續

### Requirement: 保留四 slice 與四 UPF

Runtime SHALL 提供 eMBB、URLLC、mMTC、V2X 四個 slice，並 MUST 將各 slice 的 PDU Session 選擇到其專屬 UPF、UE IP pool 與 N6 data network。

#### Scenario: 建立各 slice session

- **WHEN** 四個 UE 分別要求 eMBB、URLLC、mMTC、V2X
- **THEN** 每個 UE SHALL 建立要求 S-NSSAI 的 PDU Session
- **AND** session SHALL 經過該 slice 對應的 UPF

#### Scenario: 單一 slice 承載 1000 UE

- **WHEN** 任一 slice 要求 1000 UE 且其他 slice 為零
- **THEN** 該 slice 的 UE pool SHALL 提供 1000 個互不重複的 PDU address
- **AND** 不得配置其他 slice 的 UE pool 位址

### Requirement: 核心資料持久化

Runtime SHALL 將 subscriber 與核心網必要資料保存在 PersistentVolume，Pod 重排或一般 restart 不得清空 subscriber pool。

#### Scenario: MongoDB Pod 重建

- **GIVEN** subscriber pool 已建立
- **WHEN** MongoDB Pod 被刪除並由 Kubernetes 重建
- **THEN** 1000 筆 subscriber SHALL 仍可查詢

### Requirement: 就緒狀態反映協定依賴

Runtime SHALL 只在核心 NF、MongoDB、四個 UPF 的 N4 association、四個 gNB 的 NGAP association 與必要 N6 endpoint 都可用時回報可接受 UE。

#### Scenario: UPF 未完成 N4 association

- **WHEN** 任一 slice 的 UPF 未與 SMF 建立 N4 association
- **THEN** 該 slice SHALL 回報 not ready
- **AND** orchestrator SHALL 不得啟動該 slice UE
