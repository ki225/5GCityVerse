# 5G runtime：EKS / on-prem

此目錄包含 free5GC、UERANSIM、四個切片 UPF，以及教學情境與觀測資產。
`eks` / `onprem` 是配置版本；`k8s` 與 `on-prem` 是 `onprem` 的 CLI 相容別名。
這裡不建立 Kubernetes 叢集；地端 HTTP/WebSocket backend 位於 `backend/onprem_server.py`。
地端 AI 使用 OpenAI Responses API；獨立 adapter 位於 `backend/adapters/openai/`，
環境範例為 `overlays/onprem/ai.env.example`，並已接入地端 backend 的場景工作流程。

```text
k8s/
├── base/
│   ├── free5gc/          # 共用 values、SMF 路由、四個 UPF
│   ├── ueransim/         # 共用 values、UE ConfigMaps
│   ├── scenarios/        # 情境 Deployment / iperf3 Job 模板
│   └── observability/    # iperf3、HPA、gtp5g exporter、PFCP collector
├── overlays/
│   ├── eks/              # ECR、plane 排程、Internal NLB、AWS 網段
│   └── onprem/           # 自訂 registry、gtp5g 標籤、ClusterIP
├── platform/
│   ├── eks/              # Amazon Linux gtp5g 安裝器、Multus
│   └── onprem/           # 地端節點與 CNI 前提
├── chart-patches/        # upstream Helm 模板 patch / replacement
├── node-patches/         # gtp5g kernel patch
├── images/               # SMF / UERANSIM Docker build contexts
└── SECURITY-EXCEPTIONS.md
```

## 選擇配置

需要 Python 3.10+、PyYAML。從 repo root 執行：

```bash
python3 scripts/render-cluster-config.py --platform eks \
  --include-assets --output artifacts/config-eks

python3 scripts/render-cluster-config.py --platform onprem \
  --smf-image "$SMF_IMAGE" --ueransim-image "$UERANSIM_IMAGE" \
  --include-assets --output artifacts/config-onprem
```

兩個 image 變數必須是 `repository@sha256:<64 hex>`；地端映像由 `images/smf/`、
`images/ueransim/` 建置並提供給節點。產生器不驗證 registry 中的映像是否存在。
EKS 也接受這兩個選項；不提供 `--smf-image` 的 EKS 輸出適合配置盤點，
直接部署自訂 actuator 時須提供該映像。現有 AWS 部署腳本自行從 Terraform 取得它。

組合順序是 **base → 共用切片 → 平台 overlay → CLI 映像設定**。
輸出六份完整 Helm values、`services.yaml`、`config.json`；
`--include-assets` 另外輸出 `assets/` 下 17 份已解析的資產。
Namespace / release 名稱沿用 `free5gc`、`ueransim-city`、`upf-{slice}`，以維持 DNS 契約。
輸出目錄必須不存在，避免覆寫使用者配置；產生器不連線叢集。

單一資產可以獨立產生，例如：

```bash
python3 scripts/render-cluster-config.py --platform onprem \
  --asset observability/gtp5g-metrics-exporter.yaml
python3 scripts/render-cluster-config.py --platform onprem \
  --ueransim-image "$UERANSIM_IMAGE" \
  --asset scenarios/deployments/ueransim-iot.yaml
```

`base/` 是配置來源，不可整批 `kubectl apply -f k8s/base --recursive`：
其中有 Helm values、需要替換映像的情境模板，還有不應預設執行的 Job。
只套用產生後、使用者選定的 manifests。`overlays/` 是本專案產生器使用的 overlay，
不是 Kustomize 目錄，不使用 `kubectl apply -k`。

## 部署入口與邊界

- [EKS](../docs/deployment-eks.md)：既有 AWS Terraform / EKS scripts，已更新搬遷路徑與 base + overlay 組合。
- [On-prem](../docs/deployment-onprem.md)：既有 Kubernetes 叢集，以產生的 values 使用 Helm 部署。
- [平台範圍](../docs/k8s-eks-configuration.md)：仍依賴 AWS 的應用層與未實作內容。

地端關閉 chart Multus；節點必須先準備 gtp5g / SCTP / TUN。
MongoDB persistence 維持原設定 `false`，重建可能遺失 subscriber 資料。
映像、chart、建置套件與原始碼可使用內部鏡像；OpenAI 推論仍需連線 `api.openai.com`，不能完全斷網。

## 驗證

```bash
python3 -m unittest discover -s scripts/tests -p test_cluster_config.py -v
CLUSTER_CONFIG_HELM_DIR="$FREE5GC_HELM_DIR" \
  python3 -m unittest discover -s scripts/tests -p test_cluster_config.py -v
```

未提供已套用 chart patches 的 pinned checkout 時，Helm 測試明確 skipped。
離線配置／渲染通過不代表目標 kernel、admission、UE 註冊、PFCP、GTP-U 或 QoS 已驗證。
