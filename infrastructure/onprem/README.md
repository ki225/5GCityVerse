# 基礎設施

Helm 與 Kustomize 宣告、城市編譯器、渲染與驗證腳本。部署入口是根目錄的 `make` 與 `./scripts/setup.sh`,見[根目錄 README](../../README.md)。API 原始碼、Docker 建置內容與執行期控制器在 `backend/`。

`Chart.yaml` 直接依賴官方 [free5gc-helm](https://github.com/free5gc/free5gc-helm) `v4.2.2`(chart `1.1.7`),`upstream.lock.yaml` 釘選 Git revision。

## 部署流程

`setup.sh` 依序呼叫以下工具,每一步也能單獨執行除錯。

| 階段 | 工具 | 產出 |
|---|---|---|
| 映像值 | `scripts/build-images.py values` | `values.yaml`,並印出映像匯入指令 |
| 城市 | `examples/city-20ue/generate.py materialize` | `city.json`、`city-inputs.json`、`commission-template.json` |
| 渲染 | `scripts/render.sh` | chart 套件、`runtime.yaml`、`values-01.yaml` 等 |
| 佈建 | `backend.onprem.operations.deployment.commission_city` | 命名空間、工作負載、主機網路、`environment.json` |
| 移除 | `backend.onprem.operations.deployment.decommission_city` | 移除命名空間、PV 與主機網路 |

後端建立 15 個基線工作負載並記錄 Kubernetes UID。不要另外執行完整 Helm 安裝,會造成工作負載擁有權衝突。

## 主機需求

| 項目 | 需求 |
|---|---|
| 系統 | Ubuntu、已有 kubeadm 叢集與主要 CNI |
| 網路 | Multus、`ipvlan` 與 `static` CNI |
| 核心 | 相容的 gtp5g 與 SCTP 模組 |
| 節點標籤 | UPF 主機需要 `cityverse.io/gtp5g-ready=true` |
| 儲存 | `cityverse-local` StorageClass |
| 工具 | Git、Helm、kubectl、Python 3(msgspec、PyYAML)、Bash |
| MongoDB | 需要節點可取得的 tini donor 映像(不可在啟動時安裝套件) |

渲染本身不連線叢集,也不安裝 CNI、核心模組、StorageClass、主機網路或映像。

## 設定位置

| 設定 | 位置 |
|---|---|
| AMF、AUSF、NRF、PCF、UDM、UDR、WebUI 的資源與 nodeSelector | `free5gc.free5gc-<nf>.<nf>` |
| MongoDB 資源、StorageClass、nodeSelector | `free5gc.mongodb` |
| SMF、NSSF 資源與站點 | `city.core` |
| 服務 S-NSSAI、DNN、UE 位址池 | `city.slices` |
| gNB 身分、公尺座標、服務、資源 | 編譯後的 `city.gnbs`、`city.gnbResources` |
| Central 與 Edge/Distributed 設施 | `city.sites` |
| 啟動的 Central 與 gNB | `bootstrap.centralSiteId`、`bootstrap.selectedGnbId`、`bootstrap.additionalGnbIds` |
| 各 gNB 的 `gnb.json` | `bootstrap.gnbConfiguration`、`bootstrap.gnbConfigurations` |
| 共用 UPF 傳輸與資源 | `profiles/shared-upf.yaml`、`bootstrap.upf` |
| N3 單向延遲 | 編譯進 `city.n3Links` 的 ConnectivityProfile |

- 渲染需要明確的 `--city`,原始 chart 預設值沒有城市,會直接失敗。
- 渲染時 `--values` 可重複,後者優先,且會取代預設的 Ubuntu overlay。
- 輸入路徑由 `CITYVERSE_CITY_INPUTS_FILE` 指定,格式見[輸入說明](city_compiler/reference/INPUTS.md)。
- 站點 CPU 上限以 Central 2300m 為準。AI 不能修改站點上限。

## 多個 gNB

執行期設定檔 `runtime.json` 的 `gnbTransports` 可為每個啟動的 gNB 指定 `workload`、`networkIndex`、`n3Host`,`ranTransport` 仍是啟動 gNB 的傳輸。

| 項目 | 規則 |
|---|---|
| gNB ID | `00035<networkIndex>` |
| N2 位址 | `172.22.2.<30+networkIndex>`,皆指向 AMF `172.22.2.10` |
| N3 位址 | `<n3Subnet>.<n3Host>` |
| TAC | 全部為 `000001`(單一追蹤區) |
| 唯一性 | workload、networkIndex、n3Host 不可重複,且每個 gNB 需有兩個方向的 N3 連線 |
| 資源 | `ranResources × 啟動的 gNB 數` 不可超過 `hostEnvelope.ranReserve` |

`templates/ran.yaml` 為每個啟動的 gNB 產生 ConfigMap、Deployment 與 Service。未啟動的 gNB 只留在清單中。

## 映像

[images.yaml](images.yaml) 宣告網路用到的所有映像:用途、是自行建置(`built`)還是以 digest 釘選(`pinned`)、上游 commit 與建置輸入。`scripts/build-images.py` 只呼叫既有建置器,不推送、不匯入、不部署。

| 指令 | 說明 |
|---|---|
| `build-images.py list` | 列出角色、種類與釘選的 digest |
| `build-images.py plan <name>` | 預覽建置計畫,加 `--apply` 或改用 `build` 才會執行 |
| `build-images.py values` | 由建置收據產生 `values.yaml`,並印出節點匯入指令 |

- 一般情況由根目錄的 `make` 建置所有映像,不需直接呼叫。
- 本機映像用 `scripts/import-local-image.py` 匯入。它同時建立完整標籤與 digest 別名,並標為 CRI 管理;已有指向其他 digest 的別名時會中止。
- 這些映像不推送到遠端 registry,缺少匯入時無法靠 pull 補上。
- 渲染會拒絕未釘選的映像,並把實際引用寫入輸出目錄的 `selected-images.json`。
- gNB/UE 配對與驗證規則見 [REGISTRATION_PAIR.md](reference/REGISTRATION_PAIR.md)。

## 渲染

`scripts/render.sh` 驗證城市後輸出 chart 套件,不連線叢集。

| 檢查 | 內容 |
|---|---|
| 上游 | 核對 `upstream.lock.yaml` 的 revision 與乾淨的工作樹,首次執行會下載到 `${XDG_CACHE_HOME:-$HOME/.cache}/5gcityverse/free5gc-helm/<revision>` |
| 一致性 | 兩次渲染結果必須相同 |
| 靜態檢查 | 嚴格 lint 與 Kustomize |
| 容量 | 虛擬站點與主機容量,見下節 |

| 輸出 | 說明 |
|---|---|
| `runtime.yaml`、`Chart.lock`、chart 套件 | 渲染結果 |
| `render-settings.yaml`、`values-01.yaml` | 設定與 overlay,多個 `--values` 依序編號 |
| `virtual-sites.json`、`n3-delay.json`、`virtual-sites-validation.json` | 站點清單、延遲宣告與容量驗證報告 |

`render.sh` 預設為離線預覽,可匯出被能力檢查擋下的清單,但後處理器 `scripts/post-render.sh` 會拒絕安裝。不要為了部署設定 `CITYVERSE_OFFLINE_PREVIEW=1`。

## 虛擬站點與容量

範例宣告 8 個虛擬運算站點與 7 個 cell,全部在同一個 `free5gc-onprem` 命名空間與同一個 Kubernetes 節點。標籤 `cityverse.io/cell-id`、`cityverse.io/compute-site-id` 標示模擬位置,不提供節點、CPU 或故障隔離。

| 項目 | 說明 |
|---|---|
| 站點預算 | 邏輯上限(預設合計 6500m CPU、6528 MiB 記憶體),不保留主機容量,Kubernetes 不強制 |
| 主機包絡 | 16000m CPU、14848 MiB 記憶體 |
| 驗證時機 | `render.sh` 與 `post-render.sh` 都會檢查,固定工作負載超出站點預算或總需求超出主機包絡即失敗 |
| 支援的資源 | 單副本 Deployment 與 StatefulSet;其他種類(Pod、DaemonSet、Job、HPA)會被拒絕 |
| 計算範圍 | 含 evidence sidecar 與 init container 峰值;不含節點上其他工作負載 |

這是靜態的准入前檢查,動態 UE 准入、UPF 建立與 SMF 路由由後端負責。對照實際節點容量:

```bash
kubectl get node <節點名稱> -o json > node.json
python3 infrastructure/onprem/scripts/validate-virtual-sites.py /path/to/render/runtime.yaml --node-json node.json
```

## N3 延遲

N3 的 `delayUs` 只描述連線,渲染 ConfigMap 不會套用 netem。

執行期設定檔可加 `latencyModel {enabled, aMsPerMetre?, bMsPerMetre?, tierMs?, jitterRatio?, accessLossPerKm?, appMsPerMetre?, cellCapacityMbps?, cellQueueMs?}`(cellCapacityMbps 預設 50,每個 gNB 的 N3 每方向共享容量,0/null 關閉;cellQueueMs 預設 60,容量瓶頸前的佇列上限),編譯進 `city.transportDelay.latencyModel`。啟用時後端在 Pod 內以 tc netem 整形:

| 區段 | 介面 |
|---|---|
| 接入 | UE `ueTun0`、gNB `eth0` |
| 回程 | gNB `n3`、UPF `n3` |
| UPF 層級 | UPF `n3`、`n6` |

RTT = 2 × (接入公尺 × a + 回程公尺 × b + 層級 ms)。未設定或 `enabled` 為 false 時,啟用流程只清除先前記錄的規則。預設值與驗證在 `backend/onprem/runtime/ue/latency_model.py`。

## 可觀測性

AMF、AUSF、NRF、PCF、UDM、UDR(`values.yaml` 的 `configuration.metrics.enable`)與 SMF、NSSF(各自範本)開啟 free5GC 內建 metrics,在 port 9091 提供 `/metrics`,並帶 `prometheus.io/scrape` annotation。SMF 另外輸出 PFCP 用量回報(URR)的每個 session 流量,見 [SMF 說明](../../backend/onprem/images/smf-image/SESSION_INTENT_NATIVE.md#usage-report-metrics)。

Prometheus 不屬於城市佈建,放在獨立的 `cityverse-observability` 命名空間,destroy 不會移除:

```bash
kubectl apply -f infrastructure/onprem/observability/prometheus.yaml
kubectl -n cityverse-observability port-forward svc/prometheus 9090:9090
```

| 抓取工作 | 內容 | 間隔 |
|---|---|---|
| `free5gc-nf` | 有 annotation 的 NF pod(SBI 計數與延遲、SMF 用量回報) | 5 s |
| `kubelet-cadvisor` | 經 API server 代理的容器 CPU、記憶體、網路(只保留 `free5gc-onprem` 與本命名空間) | 10 s |
| `node-exporter` | 主機 CPU、記憶體、壓力(PSI)、網卡 | 10 s |

資料存在 emptyDir,保留 12 小時,Prometheus 重啟即清空。

## 目錄

| 路徑 | 內容 |
|---|---|
| `Chart.yaml`、`values.yaml`、`values.schema.json`、`value.yaml` | chart、預設值、結構與可編輯的映像預設 |
| `templates/` | 核心、RAN、SMF、NSSF、UPF、網路、延遲、站點清單與驗證模板 |
| `patches/` | Kustomize 補丁(AMF 使用 Recreate 策略) |
| `profiles/` | 共用 UPF 與 iperf3 central 設定 |
| `city_compiler/` | 城市編譯器,驗證 CityDefinition 與 ProfileCatalog 並產生 Helm values |
| `examples/city-20ue/` | 20 UE、4 gNB 參考城市,見[說明](examples/city-20ue/README.md) |
| `examples/metre-city/` | 零 UE 的公尺制範例,見[說明](examples/metre-city/README.md) |
| `scripts/render.sh`、`post-render.sh` | 渲染與後處理 |
| `scripts/build-images.py`、`import-local-image.py` | 映像建置計畫與本機匯入 |
| `scripts/create-host-network.sh`、`remove-host-network.sh` | 主機網路,由佈建與移除流程呼叫 |
| `scripts/validate-virtual-sites.py`、`validation/` | 容量與配對驗證 |
