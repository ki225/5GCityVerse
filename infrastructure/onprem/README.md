# On-prem IaC

只保留 **Helm／Kustomize 宣告、values 與 4 支 Bash 腳本**。
`Chart.yaml` 直接依賴官方 [free5gc-helm](https://github.com/free5gc/free5gc-helm)
`v4.2.2`／chart `1.1.7`；Git revision 鎖在 `upstream.lock.yaml`。
不包含 Python renderer、API 原始碼 ConfigMap、Docker build context、測試或 KVM 復原流程。

## 必要設定

| 設定 | `values.yaml` 位置 |
| --- | --- |
| AMF／AUSF／NRF／PCF／UDM／UDR／WebUI 資源與 nodeSelector | `free5gc.free5gc-<nf>.<nf>` |
| MongoDB 資源、storageClass、nodeSelector | `free5gc.mongodb` |
| SMF／NSSF 資源與站點 | `city.core` |
| 各 slice UPF 資源、站點與網段 | `city.slices` |
| 7 gNB 身分、座標、slice、資源 | `city.gnbs`、`city.gnbResources` |
| 3 Distributed、1 Central、4 個保留 Edge 位置 | `city.sites` |
| N3 距離延遲模型 | `city.transportDelay` |

官方一般 NF／MongoDB 模板直接沿用。該版本的 Multus SMF／NSSF／UPF 模板具有固定
slice／拓樸，因此以薄的 Helm templates 定義城市四 slice、7 gNB、N6 endpoint 和 NAD。
`patches/` 只保存 AMF Recreate 與穩定 NF identity。固定網路位址的 NF 採單副本。
增加 UPF 副本仍需新 PFCP 位址、SMF 拓樸與 session drain。
座標／容量比例不會自動建立硬體；Edge 目前僅為保留的放置目標。
啟用 `city.transportDelay` 會產生延遲計畫；**render／Helm 安裝本身不會執行 tc**。

## 環境與 render

以 Ubuntu 為主機環境，需要既有 kubeadm、primary CNI、Multus、ipvlan／static CNI binaries、相容的
gtp5g／SCTP module 與可用的 `cityverse-local` StorageClass。
UPF host 須有 `cityverse.io/gtp5g-ready=true`。實體環境須提供對應站點標籤與 N2／N3／N4／N6 網路。
MongoDB 沿用官方 tini bootstrap，首次部署需要 Debian 套件網路存取。

單機部署使用 `values-single-node.example.yaml`，先將 hostname placeholder 全部填入實際值。
僅單機模擬可執行 `sudo bash scripts/host-network.sh --apply`；不要用它取代實體 VLAN。

```bash
git clone --depth 1 --branch v4.2.2 https://github.com/free5gc/free5gc-helm.git /tmp/free5gc-helm
bash infrastructure/onprem/scripts/render.sh \
  --upstream /tmp/free5gc-helm --values /path/to/site-values.yaml \
  --output /path/to/new-render-directory
```

略過 `--values` 採實體站點模式。腳本會驗證 revision／乾淨工作樹、strict lint、
兩次 render 一致性與 Kustomize，輸出 `runtime.yaml`、`Chart.lock` 和 chart package。
render 不連線叢集，不執行 Python。

## 安裝

審查差異後，用明確 kubeconfig／context／namespace 部署：

```bash
kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n free5gc-onprem \
  apply --dry-run=server -f /path/to/render/runtime.yaml
helm upgrade --install cityverse /path/to/render/cityverse-onprem-0.2.0.tgz \
  --kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" -n free5gc-onprem \
  --create-namespace -f /path/to/site-values.yaml \
  --post-renderer infrastructure/onprem/scripts/post-render.sh
kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" label namespace free5gc-onprem cityverse.io/platform=kubeadm --overwrite
```

現場手動部署的 NF／客製映像須先審查 Helm ownership、Pod spec、PVC 和映像差異。
本次目錄清理沒有重新部署或覆蓋現場 NF。Backend 的 observer、callback、capture、
subscriber provisioning 和 UE lifecycle 由後端管理，不嵌入此 chart。

## Backend 邊界

- PFCP：`backend/onprem/operations/diagnostics/pfcp_preflight.py`
- Callback／capture helpers：`backend/onprem/operations/deployment/`
- UE 實測：`backend/onprem/operations/validation/city_smoke.py`
  （`--context`、`--kubeconfig`、`--values`、`--site-values`、`--scenario`、`--supi`）。
- NF image builds／補丁：`backend/onprem/images/`

舊 KVM、離線 recovery／stage inventory、Python renderer、四 gNB cutover 工具及
其專用測試已刪除。後端／測試的有效引用不再指向 `infrastructure/onprem/kubeadm`。

## 腳本驗證與需求

採手寫最小 CLI，依 Bash skill `docs/script-patterns.md → Argument Parsing Patterns`。

| 需求 | 實作 |
| --- | --- |
| REQ-001 官方來源鎖定 | `render.sh` 檢查 revision／dirty tree |
| REQ-002 純 IaC | Helm templates ＋ `post-render.sh` 的宣告式 patches |
| REQ-003 本機網路明確操作 | `host-network.sh` 要求 root 與 `--apply` |
| REQ-D1 N3 上下行距離延遲 | `transport-delay.yaml` 計算每對 gNB／UPF 的預算，`n3-delay.sh` 安裝 peer filter |
| REQ-D2 不覆蓋其他 shaping | 拒絕 host netns／非自有 qdisc；只移除保留 handle `c170:` |
| REQ-D3 infra 不放 API 邏輯 | Bash 僅收 PID／endpoint JSON；Kubernetes 操作與驗證放 backend |

使用 `bash -n`、system ShellCheck 及實際 Helm render 驗證。Helm contract 測試位於
`backend/onprem/validation/tests/test_infra_chart.py`。

## N3 距離延遲

單向延遲：`ceil((abs(dx)+abs(dy)) × routeStretch × fibreUsPerKm + processingUs[tier])` 微秒。
目前使用網格路徑長、繞路係數 1.3、光纖傳播 5 µs/km；額外 transport 處理預算
Edge 250 µs、Distributed 1000 µs、Central 4000 µs。後者是可調的模擬假設，
不是 3GPP 規定或「100 km 必然等於幾 ms」。不另外累加實體主機本身的延遲。

`templates/transport-delay.yaml` 輸出 `cityverse-transport-delay` ConfigMap 的
`n3-delay.json`。每個 endpoint 對應一個現存 gNB／UPF 的 `n3` 介面，
`peers` 含對端 IP、站點、tier、路徑 km 及單向 delayUs。gNB N3 egress 延遲上行；
UPF N3 egress 延遲下行；同一 UPF 的不同 gNB 各用獨立 band。
只有送往指定 N3 peer 的 IPv4 UDP 進入 netem（含 GTP-U 的所有 IP 分段；
若只比對 UDP port，非首段會被漏掉），
其他流量走不加延遲的 band。N2／N4／SBI／N6 本次不注入延遲。

Host 需要 `tc`、`jq`、`nsenter` 與 `sch_netem`／`sch_prio`／`cls_u32`。
若 Ubuntu 主機缺少模組，使用與執行中核心相符的 headers 或原始碼及 Module.symvers 編譯外掛模組，
安裝到 `/lib/modules/$(uname -r)/extra/` 後 `depmod -a`／`modprobe`；不更換核心。

```bash
# Backend／operator 先核對 Pod UID、sandbox PID、node bootID，取出該 endpoint。
jq '.endpoints["gnb-concert"]' n3-delay.json > gnb-concert-delay.json
sudo bash infrastructure/onprem/scripts/n3-delay.sh apply "$SANDBOX_PID" gnb-concert-delay.json
sudo bash infrastructure/onprem/scripts/n3-delay.sh show "$SANDBOX_PID" gnb-concert-delay.json
sudo bash infrastructure/onprem/scripts/n3-delay.sh remove "$SANDBOX_PID" gnb-concert-delay.json
```

需同時套用 gNB 與 UPF endpoint，才有完整的雙向距離效果。`c170:` 是本模組保留的 root handle。
不支援接管既有 shaping。Pod 換 namespace、rollout、主機重啟後需重新解析 PID 並套用；
目前沒有常駐 reconciliation controller，也不會自動遷移 NF／PDU session。
停用 `enabled` 或刪除 ConfigMap 不會清除仍存活 Pod 的 qdisc；先用保留的 endpoint
JSON 對兩端執行 `remove`，再停用設定。
同機驗收入口見 [backend 驗證說明](../../backend/onprem/operations/validation/TRANSPORT.md)。

依據：[tc-netem](https://man7.org/linux/man-pages/man8/tc-netem.8.html)、
[3GPP TS 23.501](https://portal.3gpp.org/desktopmodules/Specifications/SpecificationDetails.aspx?specificationId=3144)。
