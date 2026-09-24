# On-prem 節點前提

本版本使用既有 Linux Kubernetes 叢集。此目錄目前只有節點準備說明，沒有通用自動安裝器。

- UPF 候選節點必須安裝相容的 gtp5g 模組，以及 `../../node-patches/gtp5g-zero-rate-qer.patch`。
  既有 EKS installer 使用 dnf/yum，不能直接當作 Ubuntu / 任意 Linux 的安裝器。
- WSL / Docker Desktop local lab 可用 `../../../scripts/onprem/build-wsl-gtp5g.sh` 產生相容的
  `gtp5g v0.10.2` 模組。這只編譯符號相容的模組與 WSL kernel symbol table，不替換 WSL kernel、
  不重開機，也不改 `.wslconfig`。
- WSL 重啟後模組不會自動保留；用下列命令重新載入已建好的 artifact：

  ```bash
  wsl -d Ubuntu -u root -- bash /mnt/d/projects/5GCityVerse/scripts/onprem/build-wsl-gtp5g.sh load-gtp5g
  ```

  若原始 `.ko` 因 WSL BTF 驗證失敗而拒絕載入，script 會改載同一份 build 產生的 `-nobtf.ko`。
  該 fallback 只移除 `.BTF` / `.BTF.ext` section，仍會檢查 `vermagic` 與 `__versions`，並使用一般
  `insmod`；不得使用 force load。
- 確認模組與 QoS 可用後，使用 `kubectl --context "$KUBE_CONTEXT" label node "$UPF_NODE" 5gcityverse.io/gtp5g=true`。
  On-prem UPF 與節點觀測工具只排在有該標籤的 Linux 節點。
- 支援 UE TUN、NET_ADMIN 與 SCTP socket；CNI 必須支援使用到的 NetworkPolicy。
- WSL 5.15.153.1 可建立 SCTP socket，但缺少 `NF_CT_PROTO_SCTP` 與 `NETFILTER_XT_MATCH_SCTP`。
  在這種環境不要讓 AMF N2 走 kube-proxy SCTP ClusterIP/NodePort NAT，改用 headless Service 或
  AMF Pod IP 直連，避免 kube-proxy iptables sync 失敗。
- Pod / Service / node 網段不得與 UE pool 重疊；本專案 on-prem slice pools 目前使用
  `10.101.0.0/24`、`10.102.0.0/24`、`10.103.0.0/24`、`10.104.0.0/24`。
- chart Multus 預設關閉；N3/N4/N6 走普通 pod CNI，節點需提供 egress/NAT，不自動安裝 EKS 的 Multus DaemonSet / NAD。
- 所有映像須能由節點拉取；私有 registry 需設定 imagePullSecrets。
- 使用 HPA 前先準備 metrics-server；exporter / collector 另需其 manifests 宣告的 host 存取權限和主機工具。
- kind on Docker Desktop / WSL 的資料面相容性以實際 `gtp5g` 載入、UPF 建立 `upfgtp`、UE 流量成功為準。
- WSL / kind 的 UI 本機流量驗證目前採 simulator cap：`iperf3 -u -b 1M -t 120 -l 800`。實測
  120 秒 DN receiver 為 1 Mbps、`0/18751` lost，gNB UDP/4997 drops 與 `Udp InErrors` 均為 0，
  且 UE 無 `Signal lost`。這是本機 UERANSIM/RLS 穩定上限，不代表原始 concert SLA
  `80M -l 1400` 已達成；高 sender bitrate 不可當作交付證據，需看 DN receiver log 與 gNB
  `/proc/net/udp`、`/proc/net/snmp` drop counters。

部署指令見 [on-prem guide](../../../docs/deployment-onprem.md)。
