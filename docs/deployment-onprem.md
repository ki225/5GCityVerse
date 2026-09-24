# On-prem 5G runtime

這是既有 Kubernetes 叢集的 5G runtime 配置版本。地端版 AI 使用 Google AI Studio 的
Gemini Developer API；不部署地端模型。先完成 [節點前提](../k8s/platform/onprem/README.md)。所有 kubectl / Helm 指令明確指定 context，
不切換使用者的預設 kubeconfig context。

## 1. 建置映像並產生配置

以 `k8s/images/smf/Dockerfile` 和 `k8s/images/ueransim/Dockerfile` 及其各自所在目錄作為 build context。
將映像推送到節點可拉取的 registry，再設定實際的 digest：

```bash
SMF_REPOSITORY=localhost:5002/5gcityverse/smf
SMF_TAG=qer-supi-current
UERANSIM_REPOSITORY=localhost:5002/5gcityverse/ueransim
UERANSIM_TAG=v3.2.8-rls-monotonic.1

docker build --provenance=false -f k8s/images/smf/Dockerfile \
  -t "$SMF_REPOSITORY:$SMF_TAG" k8s/images/smf
docker build --provenance=false -f k8s/images/ueransim/Dockerfile \
  -t "$UERANSIM_REPOSITORY:$UERANSIM_TAG" k8s/images/ueransim
docker push "$SMF_REPOSITORY:$SMF_TAG"
docker push "$UERANSIM_REPOSITORY:$UERANSIM_TAG"

# Resolve the pushed SMF digest; keep UERANSIM on the runtime-validated immutable digest.
SMF_IMAGE="$(docker image inspect --format '{{index .RepoDigests 0}}' "$SMF_REPOSITORY:$SMF_TAG")"
UERANSIM_IMAGE="$UERANSIM_REPOSITORY@sha256:bc06482c511ea041da1798c52ceba05f3722484cce652f7a2302d9e560dc0556"
# SMF_IMAGE 和 UERANSIM_IMAGE 格式：repository@sha256:<64 hex>
python3 scripts/render-cluster-config.py --platform onprem \
  --smf-image "$SMF_IMAGE" --ueransim-image "$UERANSIM_IMAGE" \
  --include-assets --output .tmp/onprem-k8s-rendered-multi-upf
CONFIG_DIR=.tmp/onprem-k8s-rendered-multi-upf
```

不能用 stock SMF 取代自訂映像，因為本專案使用其 QER actuator。
映像 digest 語法驗證不代表 registry 映像或 kernel 相容性已驗證。
目前釘選的 UERANSIM 映像已將 UE 與 gNB 的 RLS heartbeat elapsed time 改用 monotonic clock，
避免 WSL wall-clock 校時跳動誤觸 2 秒 signal-loss threshold。若重新建置，必須先完成相同 RLS 驗證，
再同時更新本文件與 `k8s/overlays/onprem/ueransim-values.yaml` 的 digest。
`localhost:5002` 僅為本機 registry 範例。kind 節點內的 localhost 是節點自己的 loopback；
必須依 [kind local registry](https://kind.sigs.k8s.io/docs/user/local-registry/) 將這個名稱導向 registry container，
並把 registry 接到 kind network，才能沿用相同的 immutable digest reference。

本配置關閉 Multus，不要求第二張實體 NIC；N2/N3/N4/N6 走 Pod CNI。
節點的 Pod、Service、Docker 與實體網路路由均不得和 UE pools
`10.101.0.0/24`、`10.102.0.0/24`、`10.103.0.0/24`、`10.104.0.0/24` 重疊。
UPF 節點仍須先載入相容且套用 `k8s/node-patches/gtp5g-zero-rate-qer.patch` 的 gtp5g，
確認 `/proc/gtp5g/qos` 顯示 `QoS Enable: 1` 後再加上 `5gcityverse.io/gtp5g=true` label。
UERANSIM 需要 SCTP、TUN 與 NET_ADMIN；節點還必須允許 UE pool 的轉送與 NAT/回程路由。
on-prem overlay 將 AMF N2 Service 設為 headless；gNB 仍使用相同 Service DNS 名稱，
但 DNS 直接回傳 AMF Pod IP，不要求 kube-proxy 或節點 netfilter 提供 SCTP 規則。

## 2. 準備 pinned Helm chart

在 Ubuntu / WSL Bash 執行。這些步驟只準備獨立 chart checkout，不呼叫 AWS API：

```bash
export FREE5GC_HELM_DIR=/tmp/5gcityverse-onprem-helm
source scripts/lib.sh
sync_free5gc_chart
cp "$FREE5GC_HELM_DIR/charts/free5gc/charts/free5gc-smf/smf-configmap-single-upf.yaml" \
   "$FREE5GC_HELM_DIR/charts/free5gc/charts/free5gc-smf/templates/smf-configmap.yaml"
patch_free5gc_smf_multi_upf_template
patch_free5gc_upf_wrapper_template
patch_free5gc_nssf_template
patch_free5gc_smf_actuator_template
patch_free5gc_amf_headless_template
cp k8s/chart-patches/ueransim/ue-deployment.yaml \
   "$FREE5GC_HELM_DIR/charts/ueransim/templates/ue/ue-deployment.yaml"
```

目前 pinned commit 為 `0d0b4b392bbb1b099acb9a1b37c39e0647ff6d4c`。
不要使用 `install_free5gc` 等 EKS 部署函式執行地端部署；下方直接使用已產生的完整 values。

## 3. 檢查與部署

先渲染檢查；values 不是 Kubernetes manifests：

```bash
helm template free5gc "$FREE5GC_HELM_DIR/charts/free5gc" \
  -n free5gc -f "$CONFIG_DIR/free5gc-values.yaml"
helm template ueransim-city "$FREE5GC_HELM_DIR/charts/ueransim" \
  -n free5gc -f "$CONFIG_DIR/ueransim-values.yaml"
```

使用新的 `free5gc` namespace。`SMF_TOKEN_FILE` 是本地 token 檔；不要將 token 寫入 values 或 repo。

```bash
kubectl --context "$KUBE_CONTEXT" create namespace free5gc
kubectl --context "$KUBE_CONTEXT" -n free5gc create secret generic smf-qer-actuator-token \
  --from-file="token=$SMF_TOKEN_FILE"
for slice in embb urllc mmtc v2x; do
  helm upgrade --install "upf-$slice" "$FREE5GC_HELM_DIR/charts/free5gc/charts/free5gc-upf" \
    --kube-context "$KUBE_CONTEXT" -n free5gc \
    -f "$CONFIG_DIR/upf-$slice-values.yaml" --wait --timeout 30m
done
helm upgrade --install free5gc "$FREE5GC_HELM_DIR/charts/free5gc" \
  --kube-context "$KUBE_CONTEXT" -n free5gc \
  -f "$CONFIG_DIR/free5gc-values.yaml" --wait --timeout 30m
kubectl --context "$KUBE_CONTEXT" apply -f "$CONFIG_DIR/services.yaml"
```

另一個終端開 WebUI port-forward；在原終端 seed subscriber 後再啟動 UE：

```bash
kubectl --context "$KUBE_CONTEXT" -n free5gc port-forward svc/free5gc-webui-private 5000:5000
# 原終端：
FREE5GC_WEBUI_URL=http://127.0.0.1:5000 python3 scripts/seed-subscribers.py
kubectl --context "$KUBE_CONTEXT" apply -f "$CONFIG_DIR/assets/observability/iperf3-server.yaml"
helm upgrade --install ueransim-city "$FREE5GC_HELM_DIR/charts/ueransim" \
  --kube-context "$KUBE_CONTEXT" -n free5gc \
  -f "$CONFIG_DIR/ueransim-values.yaml" --wait --timeout 10m
```

WebUI 密碼有變更時依 seed script 的環境變數設定。MongoDB 預設要求 8 GiB、
`ReadWriteOnce`、`standard` StorageClass 的 PVC；不同叢集請在 on-prem overlay 或額外 values 檔覆寫。
NEF 可另開 `port-forward svc/free5gc-nef-private 8080:8080`。
ClusterIP 不會提供 AWS Lambda 跨網路路由。

## 4. 選用情境／觀測資產

產生器另提供 17 份解析完成的資產；只選擇要使用的檔案，勿遞迴套用所有 Job。
情境執行前須建立對應 subscriber 與 UE ConfigMap。
HPA 需要 metrics-server，節點 exporter / PFCP Job 需要其 host 權限及工具。
NEF/WebUI NetworkPolicy 預設允許同 namespace Pod；跨 namespace 存取需另設規則。

本版本尚未在目標地端叢集執行 admission dry-run 或 PFCP / GTP-U / QoS 端到端驗證。

## 5. 本機 app 啟動/停止

Windows / PowerShell 本機驗證使用 `scripts/onprem/`。此流程只啟動本機 backend 與 Vite frontend，
不執行 Kubernetes / Helm / EKS 部署指令，也不切換 kube context。

先建立 root `.env`，或複製 `.env.onprem.example` 後填入實際值：

```dotenv
GOOGLE_AI_STUDIO_API_KEY=<your Google AI Studio key>
GEMINI_MODEL=gemini-3.6-flash
```

`GOOGLE_AI_STUDIO_API_KEY` 只注入 backend process。launcher 會同時在 backend process 內設定
`GEMINI_API_KEY`，以相容目前的 Google adapter。frontend process 只收到 `VITE_API_URL`、
`VITE_WS_URL`、`VITE_RUNTIME_PROFILE=onprem` 與非敏感的 Vite 變數。

啟動前可做 preflight；輸出只列缺少的 secret 名稱，不印出 `.env` 內容：

```powershell
.\scripts\onprem\Start-OnPrem.ps1 -PreflightOnly
```

要讓 `:8000` backend 連到本機 kind/free5GC runtime，必須明確 opt in：

```powershell
.\scripts\onprem\Start-OnPrem.ps1 -UseLocalKubernetes -PreflightOnly
.\scripts\onprem\Start-OnPrem.ps1 -UseLocalKubernetes
```

`-UseLocalKubernetes` 使用 repo 內的 `.cache\onprem\kubeconfig`、context
`kind-5gcityverse-onprem`、`.tools\kubectl-1.34.0\kubectl.exe` 與 namespace `free5gc`。
launcher 會先用這組明確參數檢查 namespace，再只把以下非 secret runtime contract 注入 backend process：
`CITYVERSE_LOCAL_KUBERNETES_ENABLED=true`、`CITYVERSE_KUBECONFIG`、`CITYVERSE_KUBE_CONTEXT`、
`CITYVERSE_KUBECTL`、`CITYVERSE_KUBE_NAMESPACE`。
backend 的 kubectl 呼叫仍必須自行帶 `--kubeconfig`、`--context`、`--namespace` 與 timeout。
launcher 不設定、不切換，也不依賴使用者的預設 kubeconfig context；若要求的 context 不是
`kind-5gcityverse-onprem`，或 repo-local kubeconfig/kubectl 不存在，會 fail closed。
未傳 `-UseLocalKubernetes` 時，launcher 會把 backend 的 `CITYVERSE_LOCAL_KUBERNETES_ENABLED`
固定為 `false`，避免 parent shell 或 `.env` 內殘留值讓 runtime 意外連到 live cluster。
`-UseLocalKubernetes` 不能搭配 `-UseExistingBackend`，因為 launcher 無法替已存在的 `:8000`
process 補注入這些環境變數；請先停止既有 backend，再由 launcher 重新啟動。

預設啟動：

```powershell
.\scripts\onprem\Start-OnPrem.ps1
```

若 backend 已由另一個終端或驗證流程啟動，改用：

```powershell
.\scripts\onprem\Start-OnPrem.ps1 -UseExistingBackend
```

預設位址：

- backend: `http://127.0.0.1:8000`
- websocket: `ws://127.0.0.1:8000/ws`
- frontend: `http://127.0.0.1:5173`

預設 backend command 是：

```powershell
python backend/onprem_server.py
```

`-BackendHost` / `-BackendPort` 會以 `CITYVERSE_HOST` / `CITYVERSE_PORT` 注入 backend process。
`-FrontendHost` / `-FrontendPort` 會套用到 Vite command，並產生對應的 `VITE_API_URL` / `VITE_WS_URL`。
launcher 也會固定注入 `VITE_RUNTIME_PROFILE=onprem`，避免 production mode 預設選回 cloud profile。

若 backend entry point 或參數改名，在 `.env` 設定 `ONPREM_BACKEND_COMMAND` 或呼叫時傳入 `-BackendCommand`。
若 frontend command 改名，設定 `ONPREM_FRONTEND_COMMAND` 或傳入 `-FrontendCommand`。

launcher 使用 `Start-Process -WindowStyle Hidden` 背景啟動，stdout/stderr 分別寫入
`.tmp/onprem/logs/`。launcher 會先寫入 starting state，再等 backend `/health` 與 frontend `/` 回應，
成功後才更新為 ready 並回報；若 readiness 失敗，會回報失敗 URL 與 log 路徑，並停止本次啟動中由 launcher 管理的 process。
若仍有 listener process 存活，launcher 會保留 recovery state，供 `Stop-OnPrem.ps1` 精準停止。
`.tmp/onprem/runtime.json` 只保存命令、PID、開始時間、URL 與 log 路徑，不保存 dotenv 值；
需要隔離驗證時可用 `-StateFile` 指到另一個 runtime JSON。

停止：

```powershell
.\scripts\onprem\Stop-OnPrem.ps1
```

stop script 只讀取 `.tmp/onprem/runtime.json` 內記錄的 backend/frontend PID，確認開始時間相符後，
停止該 PID 與其 child processes；不掃 port，也不殺未記錄的服務。以 `-UseExistingBackend` 啟動時，
既有 backend 不會記錄為 launcher-owned process，也不會被 stop script 停止。

## AI：Google AI Studio / Gemini API

環境範例為 `k8s/overlays/onprem/ai.env.example`，程式與使用說明位於
[Google adapter](../backend/adapters/google/README.md)。本機 app launcher 使用 root `.env` 的
`GOOGLE_AI_STUDIO_API_KEY`，並只在 backend process 內轉成 adapter 目前讀取的 `GEMINI_API_KEY`。
設定 `GEMINI_API_KEY`、`GEMINI_MODEL` 後仍可獨立呼叫 adapter CLI：

```bash
python3 backend/adapters/google/gemini.py --prompt "請用一句話說明 5G 網路切片。"
```

API key 僅供 server-side 使用；後續 backend Deployment 以 Secret 注入。
目前 5G 配置產生器不載入這份環境範例。
此版本是地端工作負載搭配 Google 雲端 AI，必須能以 HTTPS 連線到 `generativelanguage.googleapis.com`。
若網路無法連到 Google API，5G Kubernetes runtime 仍可部署與觀測，但 AI 文字生成/規劃功能會失敗，
不會自動回退成本地模型。
