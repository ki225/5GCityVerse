# Proposal: Replace On-Prem free5GC Runtime

## Why

目前 on-prem runtime 以 kind、修改上游 Helm chart、單一代表 UE 與 log 字串衍生計數組成，無法證明前端設定的人數等於核心網實際註冊及建立 PDU Session 的 UE 數。此次變更建立唯一、可重現且可驗收的 kubeadm 多節點部署，使 0 至 1000 個 UE 都具有真實 NAS registration、PDU Session、UPF tunnel 與 N6 流量證據。

## What Changes

- **BREAKING**：on-prem 唯一支援平台改為 Linux kubeadm 多節點 Kubernetes；移除 kind、Docker Desktop 與單節點模擬路徑。
- **BREAKING**：以固定版本的官方 `free5gc/free5gc-helm` dependency 取代複製及 patch 上游 chart 的流程。
- 保留 eMBB、URLLC、mMTC、V2X 四個 slice，並讓每個 slice 對應獨立 UPF、UE IP pool 與 N6 data network。
- 以 Multus 建立 N2、N3、N4、N6 網路，並將 UPF 固定到已載入 `gtp5g` 的 worker。
- 預先建立 1000 筆可重複套用的 subscriber pool。
- 前端及 API 改為分別接受四個 slice 的 UE 數量，總和限制為 1000。
- 以 UERANSIM worker shard 動態建立精確 UE 數量，每個 shard 最多 250 UE。
- 將成功條件改為 AMF registration、SMF PDU Session、UPF tunnel、PDU IP 與逐 UE N6 流量的交叉驗證。
- 移除後端合成 UE、PDU Session、流量數據及以單一成功 log 推算人數的路徑。
- 以 1、10、100、500、1000 UE 的階段性驗收進行受控切換與 rollback。

## Capabilities

### New Capabilities

- `onprem-kubeadm-platform`: 定義唯一支援的多節點平台、節點角色、核心模組、Multus 與部署前檢查。
- `onprem-free5gc-runtime`: 定義官方 Helm dependency、四 slice／四 UPF 拓撲與核心網就緒條件。
- `onprem-subscriber-pool`: 定義 1000 筆 subscriber 的身分、slice 權限、持久化與冪等 provisioning。
- `onprem-ue-orchestration`: 定義四 slice UE 輸入、精確 sharding、generation 收斂及 scale lifecycle。
- `onprem-session-verification`: 定義核心網、資料面與逐 UE 流量的真實性證據和 API 狀態。
- `onprem-runtime-migration`: 定義舊 runtime 的停用、階段性驗收、切換、清理及 rollback。

### Modified Capabilities

- 無；專案目前尚未建立 OpenSpec capability baseline，本 change 建立第一組 on-prem capability。

## Impact

- 影響 on-prem Kubernetes、Helm、Multus、subscriber provisioning、UERANSIM orchestration、backend API、WebSocket 狀態與前端 UE 控制元件。
- 需要 kubeadm Linux cluster、containerd、主要 CNI、Multus、SCTP、StorageClass、可用 N2/N3/N4/N6 網段及 UPF worker 上的 `gtp5g`。
- 既有 on-prem 腳本、kind 設定、chart patch、代表 UE 與合成計數測試將被替換或刪除。
- EKS、雲端 runtime、雲端 adapter 及其部署資產不改變行為。

## Rollback

- 切換前保存既有 MongoDB、values、rendered manifests 與映像版本。
- 新 runtime 未通過任何驗收閘門時，backend 不得指向新 runtime。
- 切換失敗時停止新 UERANSIM／UPF、還原舊 namespace 與資料，並恢復先前 backend runtime selector。
- 只有在 1000 UE 完整驗收後，才移除舊 on-prem 資產；移除前 rollback 保持可執行。

## Out of Scope

- EKS 或其他雲端平台的重構。
- Kubernetes control-plane 高可用化、自動裸機佈建或作業系統生命週期管理。
- 真實無線電、實體 USIM 或每個模擬 UE 使用獨立密鑰。
- 超過 1000 個同時連線 UE 的容量承諾。
