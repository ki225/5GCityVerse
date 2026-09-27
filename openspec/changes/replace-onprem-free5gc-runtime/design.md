# Design: Replace On-Prem free5GC Runtime

## Context

現有 on-prem 路徑將 kind、外部 chart checkout 後 patch、自訂映像、代表 UE 與 backend 衍生數值組合成 runtime。這些機制讓部署來源難以重現，也無法用一致資料證明要求的 UE 數量已在核心網完成 registration、PDU Session 及 user-plane 流量。

本設計只替換 on-prem free5GC／UERANSIM Kubernetes runtime。EKS 與雲端 adapter 保持現狀。已核准的產品邊界是四個可獨立設定的 slice，總 UE 數 0 至 1000，且 1000 個 UE 必須逐一通過真實資料路徑驗證。

## Goals / Non-Goals

### Goals

- 建立一條 kubeadm 多節點 on-prem 部署路徑。
- 使用未修改的官方 free5GC Helm dependency 與專案自有 overlay。
- 保留四 slice／四 UPF 行為並支援任一 slice 承載最多 1000 UE。
- 讓 subscriber、UE、registration、session、tunnel、IP 與流量形成可追溯證據鏈。
- 讓 scale-up、scale-down、失敗及 backend 重啟均由宣告式 desired state 收斂。

### Non-Goals

- 不支援 kind、minikube、Docker Desktop 或單節點 fallback。
- 不修改官方 chart template，也不維護 chart fork。
- 不改寫 EKS 部署或共用雲端 API。
- 不把 UERANSIM 宣稱為實體 UE；它提供真實 5G 協定與 PDU data path，但 shard 內 UE 可共用認證參數。

## Architecture

```text
On-prem UI
   │ desired counts: embb, urllc, mmtc, v2x
   ▼
On-prem Backend API ─────── Generation/Evidence Store
   │                                  ▲
   ▼                                  │
UE Orchestrator ───────────── Session Verifier
   │                                  ▲
   ├── gNB-eMBB  ─ UE shards ─────────┤
   ├── gNB-URLLC ─ UE shards ─────────┤
   ├── gNB-mMTC  ─ UE shards ─────────┤
   └── gNB-V2X   ─ UE shards ─────────┤
                    │ N1/N2/N3         │
                    ▼                  │
 AMF ─ SMF ─ AUSF/UDM/UDR/NRF ─ MongoDB
        │ N4
        ├── UPF-eMBB  ─ N6-eMBB
        ├── UPF-URLLC ─ N6-URLLC
        ├── UPF-mMTC  ─ N6-mMTC
        └── UPF-V2X   ─ N6-V2X
```

建議最低硬體角色為一個不承載一般 workload 的 control-plane，加上 core、UPF、RAN 三類 worker。角色可合併到較少 worker 供開發使用，但正式 1000 UE 驗收必須記錄實際節點、CPU、記憶體、NIC 與 placement，且不得退化成單節點叢集。

## Decisions

### 1. kubeadm 是唯一平台基線

使用 kubeadm 建立標準多節點 Kubernetes。主 CNI 負責 Pod／Service 網路，Multus 額外承載 N2、N3、N4、N6。選擇 kubeadm 是為了直接控制 SCTP、host NIC、routing、sysctl、`gtp5g`、node labels 與 privileged workload。

替代方案：kind 無法代表正式 multi-NIC／kernel data plane；k3s 增加非必要發行版差異；RKE2 雖適合維運，但不是本次唯一基線。

### 2. 官方 Helm dependency 保持唯讀

Parent chart 鎖定官方 `free5gc/free5gc-helm` v4.2.2 對應的 immutable Git revision／chart artifact，並提交 dependency lock。專案差異只存在於 values、NetworkAttachmentDefinition、policy、provisioning Job、orchestrator 與 verifier manifest。CI 會檢查安裝流程未修改 dependency cache 或 upstream template。

替代方案：繼續 checkout 後 patch 會讓 render 結果依賴命令順序；維護 fork 則擴大升級責任，兩者均不採用。

### 3. 四個 slice 對應四個 UPF

保留既有識別：eMBB `SST 1 / SD 000001`、URLLC `SST 2 / SD 000002`、mMTC `SST 3 / SD 000004`、V2X `SST 4 / SD 000005`。每個 slice 有獨立 UPF、N3/N6 attachment 與 UE pool：

| Slice | UE pool | 最大要求 UE |
|---|---|---:|
| eMBB | `10.101.0.0/21` | 1000 |
| URLLC | `10.102.0.0/21` | 1000 |
| mMTC | `10.103.0.0/21` | 1000 |
| V2X | `10.104.0.0/21` | 1000 |

總和仍限制為 1000。`/21` 為位址與系統保留量提供餘裕，並避免舊 `/24` 無法讓單一 slice 承載 1000 UE。

### 4. Subscriber pool 與 runtime allocation 分離

安裝後以 Job/API 建立 1000 筆唯一 SUPI，所有 subscriber 允許四個 slice。每次 generation 只配置其中一部分 SUPI，且同一 SUPI 同時間只能屬於一個 slice。Provisioning 以 SUPI 作為冪等鍵，重跑時更新預期欄位而不新增副本。

UERANSIM multi-UE process 會遞增 IMSI，但同一 shard 共用認證材料。因此每個最多 250 UE 的 shard 使用一組憑證，subscriber pool 中對應 SUPI 使用相同 shard credential。這保留唯一 SUPI、NAS context、PDU Session 與 IP，但不宣稱每張模擬 USIM 有獨立密鑰。

### 5. 每 slice 固定 gNB，UE 依 shard 動態收斂

四個 gNB 長期存在並各自宣告對應 slice；只有在 gNB 已向 AMF 建立 NGAP association 後，orchestrator 才建立 UE workload。每個 UE shard 最多 250 UE，最後一個 shard使用精確餘數。總 shard 數由各 slice 分別向上取整，因此可能大於四，但總 UE 不超過 1000。

Scale-up 使用可配置批次，預設每批 50 UE、批次間隔 2 秒。Scale-down 先停止目標 shard／重建尾端 shard，再等待核心網 context 與 tunnel 消失。數量為零時刪除該 slice 所有 UE shard，但保留 gNB。

### 6. Generation 是唯一 desired-state 單位

每次有效目標變更建立單調遞增 generation ID，保存四 slice 目標值、SUPI allocation、workload UID、狀態與證據。完全相同的目標直接回傳目前 generation，不建立新 generation。新的不同目標取代舊 generation；orchestrator 不並行執行兩個收斂流程。Backend 重啟時以 Kubernetes objects、subscriber allocation 與核心網觀測重建狀態，不使用 process memory 恢復數字。

狀態依序為 `requested`、`provisioning`、`starting`、`registering`、`establishing_pdu`、`verifying_traffic`、`established`。停止和異常使用 `scaling_down`、`stopped`、`degraded`、`failed`、`verification_unavailable`。

### 7. 成功由多來源證據決定

Verifier 為每個 SUPI 收集 UE process、AMF registration、SMF session、UPF/PFCP/GTP tunnel、PDU IP、slice/UPF mapping 與 N6 probe 結果。實作優先使用 NF 暴露的結構化 API／Prometheus metrics；若版本未提供逐 UE 查詢，使用唯讀 NF state collector 或具 SUPI/session key 的結構化事件。不得用「某行成功 log 出現一次」乘上要求數量。

流量 probe 必須在 UE network namespace 內明確綁定該 UE TUN interface，送往對應 N6 test endpoint。每個 UE 至少一次 request/reply 成功，並保存來源 interface、PDU IP、目的位址、時間及結果。所有計數完全相符並穩定 60 秒後，generation 才能成為 `established`。

### 8. API 保留部分成功與證據來源

前端輸入為 `embb`、`urllc`、`mmtc`、`v2x` 四個非負整數，單項及總和最大 1000。狀態 API/WebSocket 對整體與每 slice 回傳 `requested`、`allocated`、`registered`、`pduEstablished`、`trafficVerified`、`failed`、generation ID、觀測時間與 evidence source。`997/1000` 必須保持部分成功，不能顯示為 1000。

### 9. 受控替換而非原地 patch

先備份舊 MongoDB、values、rendered manifests、映像 digest 及 backend selector，再停止會衝突的舊 UERANSIM／UPF。新 runtime 安裝完成後依序執行 1、10、100、500、1000 UE gate。只有最後一個 gate 通過，backend 才切換預設 runtime；之後才移除 kind、patch pipeline、代表 UE 與合成數據路徑。

## Failure Handling

- Preflight 任一必要能力缺失時停止安裝，列出節點與失敗條件。
- gNB 未建立 NGAP association 時，不建立該 slice 的 UE。
- Subscriber 認證失敗時停止受影響 shard，回傳失敗 SUPI，不重複配置同一身分掩蓋錯誤。
- PDU Session 未建立時不執行流量 probe。
- 任一證據來源不可用時使用 `verification_unavailable`，不得降級成推測或合成值。
- Timeout 後保存診斷 artifact，清除不完整 UE workload，並保留核心網供調查或明確執行 rollback。
- Scale-down 後若 context 未在期限內消失，狀態為 `degraded` 並列出殘留 SUPI/session/tunnel。

## Risks / Trade-offs

- [四個 UPF 需要更多 NIC、路由與 kernel 資源] → 以 node label、Multus preflight、固定網段與容量文件降低部署差異。
- [1000 UE registration 形成尖峰] → 預設 50 UE batch、2 秒間隔，並在 gate 中記錄 NF latency、restart 與資源壓力。
- [官方 chart 欄位不足以表達拓撲] → 只用 wrapper manifests 與 values；若仍需修改 upstream template，change 驗收失敗並回到設計審查，不偷偷恢復 patch。
- [共享 shard credential 不等同真實 USIM] → API 與文件明確揭露；驗收承諾是唯一 UE identity/context/session/data path，而非唯一密鑰。
- [NF 觀測介面因版本變動] → 將 verifier 封裝成 versioned adapter，啟動時執行 capability probe並 fail closed。

## Migration Plan

1. 建立 kubeadm platform preflight 與 inventory，確認節點角色、SCTP、Multus、storage、NIC、routing、`gtp5g`。
2. 鎖定官方 chart dependency並產生可重現 render artifact。
3. 備份既有 MongoDB、設定與映像資訊；停止舊 RAN/UPF workload。
4. 部署 core、MongoDB、四 UPF、四 gNB、N6 endpoints、orchestrator 與 verifier。
5. 冪等建立 1000 subscriber，驗證無重複 SUPI。
6. 依序通過 1、10、100、500、1000 UE gate；每個 gate 都要求 registration、session、tunnel、IP、流量與 60 秒穩定期。
7. 切換 on-prem backend runtime selector並執行 UI/API end-to-end 驗收。
8. 移除舊 kind、patch、代表 UE與合成計數資產，更新文件。

Rollback 在第 8 步前可透過停止新 workload、還原 MongoDB 與舊 manifests、恢復 backend selector 完成。第 8 步開始前必須保存可重建舊 runtime 的標記或 artifact。
