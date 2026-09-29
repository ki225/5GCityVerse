# EKS / on-prem 配置範圍

共用配置與平台差異已拆分；完整目錄結構與產生器用法見 [k8s/README.md](../k8s/README.md)。

| 範圍 | 共用來源 | EKS | On-prem |
|---|---|---|---|
| free5GC / UERANSIM | `k8s/base/{free5gc,ueransim}/` | `overlays/eks/*-values.yaml` | `overlays/onprem/*-values.yaml` |
| 四個 UPF | `base/free5gc/slices/` | plane 排程 | gtp5g Linux 節點標籤 |
| NEF / WebUI 入口 | 固定 release / selector 契約 | Internal NLB、AWS subnet ingress | ClusterIP、同 namespace ingress |
| 情境與觀測 | `base/scenarios/`, `base/observability/` | runtime overlay 解析 ECR / plane | runtime overlay 解析自訂 registry / gtp5g 標籤 |
| UE 設定 | `base/ueransim/ue-config/` | 共用 PLMN / subscriber / slice 設定 | 同左 |
| 核心模組與 CNI | `node-patches/` | `platform/eks/` 的 Amazon Linux installer / Multus | `platform/onprem/README.md` 的人工準備前提 |
| 自訂映像 | `k8s/images/{smf,ueransim}/` | ECR | 節點可存取的 registry |
| Helm 模板 | `k8s/chart-patches/` | 使用相同 pinned upstream chart | 同左 |

選項為 `--platform eks|onprem`，保留 `k8s` / `on-prem` 作為 onprem 別名。
產生器離線寫檔，不改 kubeconfig，也不建立或修改任何叢集。
原始來源、歷史 artifact 與第三方 chart cache 的角色不同；搬遷不改寫歷史證據。

部署請使用 [EKS guide](deployment-eks.md) 或 [on-prem guide](deployment-onprem.md)。
`scripts/deploy.sh` / `start.sh` / `stop.sh` / `destroy.sh` 仍是 EKS/AWS 入口。
On-prem 使用產生的 values 與 guide 中的 Helm 命令。

## 尚未實作：完整地端應用

`backend/aws-app/` 仍使用 EKS client、Lambda、Bedrock、DynamoDB、API Gateway。
`infrastructure/terraform/` 仍建立 AWS 網路、EKS、IAM、應用與前端託管資源。
地端 AI provider 使用 OpenAI Responses API；
`backend/adapters/openai/openai_client.py` 提供獨立文字生成呼叫，環境範例位於 `k8s/overlays/onprem/ai.env.example`。
地端 HTTP/WebSocket backend、狀態儲存與 agent loop 位於 `backend/onprem_server.py`；
AWS frontend 與 backend 維持原本的獨立部署路徑。
地端模型服務已不在此版本需求內，AI 推論改由 OpenAI 雲端執行。
選擇 onprem 配置不會自動使目前 AWS frontend / backend 控制地端叢集。

映像、chart、原始碼與套件可準備內部鏡像；OpenAI 推論仍需對 `api.openai.com` 的 HTTPS 連線，
因此目前選定的 AI 模式不支援完全斷網。

## 驗證界線

回歸測試檢查配置合併、平台別名、映像格式、輸出保護、17 份 runtime 資產與 Helm 渲染。
搬遷前後的 EKS / 原 k8s 六組 values 與入口資源另以本地備份快照比對。
測試不代表目標叢集 admission、UE 註冊、PFCP、GTP-U 或 QoS 已經跑通。
