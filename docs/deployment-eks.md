# EKS 版本

共用設定位於 `k8s/base/`，AWS 差異位於 `k8s/overlays/eks/`。
節點安裝器位於 `k8s/platform/eks/`；容器 build context 位於 `k8s/images/`。

先安裝既有部署工具及 Python 的 PyYAML。完整 AWS 部署入口維持：

```bash
AWS_PROFILE=<YOUR_PROFILE> AWS_REGION=ap-northeast-1 ./scripts/deploy.sh
```

`scripts/start.sh`、`stop.sh`、`destroy.sh` 仍管理 EKS/AWS。
這些腳本沒有 on-prem 模式，請勿用它們管理地端叢集。
部署仍包含原有 Terraform plan 審閱流程；本次搬遷沒有執行任何部署。

Helm 配置載入順序：

| Release | 輸入 |
|---|---|
| free5gc | `base/free5gc/values.yaml` → `base/free5gc/slices/smf-multi-slice-values.yaml` → `overlays/eks/free5gc-values.yaml` → 自訂 SMF CLI 設定 |
| ueransim-city | `base/ueransim/values.yaml` → `overlays/eks/ueransim-values.yaml` → 自訂 UERANSIM CLI 設定 |
| upf-{slice} | `base/free5gc/slices/upf-{slice}-values.yaml` → `overlays/eks/upf-values.yaml` |

使用者可分別覆寫 `FREE5GC_VALUES` / `FREE5GC_PLATFORM_VALUES`、
`UERANSIM_VALUES` / `UERANSIM_PLATFORM_VALUES`、`SLICE_DATA_PLANE_DIR` / `UPF_PLATFORM_VALUES`。
共同檔案與平台檔案皆須提供；單獨使用 base 不包含 EKS 排程／映像設定。

配置檢閱與情境資產產生：

```bash
python3 scripts/render-cluster-config.py --platform eks \
  --include-assets --output artifacts/config-eks
```

EKS 的 exporter / PFCP collector 由資產產生器套用 `plane=user-plane`。
`switch-scenario.sh` 也透過產生器解析 UE 映像，避免直接套用 base 的映像占位值。
歷史部署證據和 cache 不隨檔案搬遷改寫。
