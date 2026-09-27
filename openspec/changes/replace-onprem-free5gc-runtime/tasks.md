# Tasks

## 1. OpenSpec 與基線保護

- [ ] 1.1 建立目前 on-prem runtime inventory 與 EKS 不變清單；以檔案清單及既有雲端測試結果驗證範圍。
- [ ] 1.2 新增規格對應測試矩陣，將六個 capability 的每個 scenario 對應到自動測試或具體驗證命令。
- [ ] 1.3 保存舊 MongoDB、values、rendered manifests、映像 digest 與 runtime selector；以可讀取的備份索引驗證 rollback 輸入完整。

## 2. kubeadm 平台與 preflight

- [ ] 2.1 建立 kubeadm 多節點 inventory、節點 label/taint 與最低資源文件；以 `kubectl get nodes -o wide --show-labels` 驗證角色。
- [ ] 2.2 實作 SCTP、containerd、主 CNI、Multus、StorageClass、N2/N3/N4/N6 NIC、IP forwarding、routing 與 `gtp5g` preflight；每個缺失條件須有失敗測試。
- [ ] 2.3 建立 Multus NetworkAttachmentDefinition 與四組 N3/N6 網路；以跨 Pod probe、路由表及介面位址驗證隔離。

## 3. 官方 free5GC runtime

- [ ] 3.1 建立 parent chart，鎖定 `free5gc/free5gc-helm` v4.2.2 immutable revision 與 dependency lock；以兩次 clean render checksum 相同驗證可重現性。
- [ ] 3.2 以 values 與額外 manifest 配置 MongoDB、核心 NF、四 S-NSSAI 與四 UPF；以 Helm schema/render 測試及 NF readiness 驗證。
- [ ] 3.3 新增檢查阻止 install pipeline 修改 upstream chart/template；以故意修改 dependency cache 的負向測試驗證 fail closed。
- [ ] 3.4 驗證每個 slice 的 SMF selection、UPF selection、UE `/21` pool 與 N6 endpoint；以一個 UE 每 slice 的 session evidence 驗證 mapping。

## 4. Subscriber pool

- [ ] 4.1 實作 1000 筆 subscriber provisioning 與四 slice 訂閱資料；以唯一 SUPI 查詢及總數驗證。
- [ ] 4.2 使 provisioning 可安全重跑並修正 drift；連續執行兩次後，資料筆數與內容 checksum 必須不變。
- [ ] 4.3 建立 shard credential 與 SUPI range 的不可重疊映射，並確保 secret 不出現在 ConfigMap、log 或前端回應；以 manifest scan 與 API 測試驗證。

## 5. UE orchestration

- [ ] 5.1 將 on-prem API 與前端輸入改成四個 slice 數量，驗證非負整數、單項上限與總和 1000；加入邊界與錯誤測試。
- [ ] 5.2 部署四個固定 gNB 並新增 NGAP readiness gate；在 AMF 不可達時驗證 UE workload 不會建立。
- [ ] 5.3 實作每 shard 最多 250 UE 的精確配置、尾端餘數與 SUPI allocation；用 0、1、249、250、251、999、1000 及跨 slice 組合測試驗證。
- [ ] 5.4 實作 generation 取代、冪等 reconciliation、批次 scale-up 與 scale-down；以重複請求、競爭請求及 backend restart 測試驗證。
- [ ] 5.5 在 scale-down 後等待 registration、session 與 tunnel 清除，並對殘留 context 回報 `degraded`；以故障注入驗證。

## 6. 真實 session 與流量驗證

- [ ] 6.1 實作 versioned NF evidence adapter，收集逐 SUPI AMF registration 與 SMF PDU Session；在來源不可用時驗證狀態為 `verification_unavailable`。
- [ ] 6.2 收集逐 session UPF/PFCP/GTP tunnel、slice mapping 與 PDU IP，拒絕重複或錯誤網段；加入資料面錯配測試。
- [ ] 6.3 從每個 UE TUN interface 向對應 N6 endpoint 發送 request/reply probe並保存證據；禁止使用 backend 生成的 bytes/latency，加入負向測試。
- [ ] 6.4 實作 60 秒穩定窗口與精確完成判斷；驗證 `997/1000` 保持部分成功且不變成 `established`。
- [ ] 6.5 對 API/WebSocket 暴露 requested、allocated、registered、pduEstablished、trafficVerified、failed、generation、source 與 timestamp；加入契約測試。

## 7. UI 與操作介面

- [ ] 7.1 提供 eMBB、URLLC、mMTC、V2X 四個控制值與總數提示；以前端元件測試驗證 0 至 1000 邊界。
- [ ] 7.2 顯示 generation lifecycle、每 slice 實際計數、部分成功、證據時間與錯誤；以 WebSocket 重連及 stale generation 測試驗證。
- [ ] 7.3 清楚標示 UERANSIM、共享 shard credential 與真實 PDU data path 的語意，避免把模擬 UE 描述為實體 USIM。

## 8. 階段性驗收與切換

- [ ] 8.1 依序執行 1、10、100、500、1000 UE gate；每個 gate 保存 per-UE registration、session、tunnel、IP、traffic evidence 與 60 秒穩定結果。
- [ ] 8.2 在 1000 UE gate 記錄 cluster inventory、Pod restart、NF latency、CPU、memory、NIC throughput 與失敗 UE；驗證總數完全相符而非抽樣。
- [ ] 8.3 通過全部 gate 後切換 on-prem backend selector並執行 UI 到 N6 的 end-to-end 測試；確認 EKS 測試基線未改變。
- [ ] 8.4 演練一次 rollback：停止新 workload、還原資料與舊 selector；將耗時與結果保存為驗收 artifact，再恢復新 runtime。

## 9. 舊 runtime 清理與文件

- [ ] 9.1 移除 kind 設定、local registry 假設、chart patch pipeline、單一代表 UE、log 乘數與 backend 合成流量路徑；以 repository search 及負向測試驗證不存在可執行入口。
- [ ] 9.2 更新 on-prem 安裝、操作、故障排除、容量與 rollback 文件；從乾淨 kubeadm cluster 依文件重建並通過 1 UE smoke test。
- [ ] 9.3 執行 backend、frontend、Helm/render、Kubernetes policy、OpenSpec strict validation 與 EKS regression suite；保存命令、版本、結果與未配置項目。
