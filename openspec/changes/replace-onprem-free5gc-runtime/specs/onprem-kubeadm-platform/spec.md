# Delta for On-Prem kubeadm Platform

## Purpose

定義 on-prem 5G runtime 唯一受支援的 Kubernetes 平台、必要主機能力、節點角色與多網路邊界，使部署前即可拒絕無法提供真實 user plane 的環境。

## ADDED Requirements

### Requirement: 唯一支援 kubeadm 多節點平台

On-prem runtime SHALL 只在 Linux kubeadm 多節點 Kubernetes 上宣告受支援，且正式驗收叢集 MUST 包含 control-plane、core、UPF 與 RAN 排程角色，不得使用 kind、Docker Desktop、minikube 或單節點 fallback 完成正式驗收。

#### Scenario: 在受支援平台部署

- **GIVEN** kubeadm cluster 具有必要 worker role
- **WHEN** 操作者啟動 on-prem 安裝
- **THEN** 平台檢查 SHALL 接受該 cluster 並輸出實際節點角色

#### Scenario: 拒絕 kind 或單節點環境

- **WHEN** 安裝目標是 kind 或只有一個可排程節點
- **THEN** 安裝 SHALL 在部署 free5GC 前停止
- **AND** 結果 SHALL 明確指出不受支援的平台條件

### Requirement: 部署前能力檢查

平台 SHALL 在安裝前驗證 container runtime、Kubernetes 版本相容性、SCTP、主要 CNI、Multus、可用 StorageClass、IP forwarding、必要 sysctl、N2/N3/N4/N6 介面與路由，以及 UPF worker 上可用的 `gtp5g`。

#### Scenario: 必要能力完整

- **WHEN** 所有節點與網路能力符合需求
- **THEN** preflight SHALL 回傳逐項成功結果及偵測到的版本和介面

#### Scenario: 缺少 gtp5g

- **GIVEN** 指定 UPF worker 未載入 `gtp5g`
- **WHEN** 執行 preflight
- **THEN** preflight SHALL 失敗並指出受影響節點
- **AND** UPF SHALL 不得被部署到其他未驗證節點

### Requirement: 分離 5G 網路

平台 MUST 使用 Multus 或等價的額外 Kubernetes 網路 attachment 分離 N2、N3、N4、N6，且 Pod/Service 預設 CNI 不得成為 N3 或 N6 user-plane 的唯一資料路徑。

#### Scenario: 驗證網路 attachment

- **WHEN** runtime 完成部署
- **THEN** AMF、SMF、UPF 與 gNB SHALL 具有規格要求的額外介面及位址
- **AND** verifier SHALL 能確認 N3/N6 封包經過指定 attachment

### Requirement: 依能力排程 workload

平台 SHALL 以 node label、affinity、taint/toleration 或等價約束，將 UPF、RAN 與 core workload 排程到符合各自 kernel、NIC、CPU 和 storage 條件的節點。

#### Scenario: 無合格 UPF 節點

- **WHEN** cluster 中不存在通過 UPF preflight 的節點
- **THEN** UPF workload SHALL 保持未部署或不可就緒
- **AND** runtime SHALL 不得回報 ready
