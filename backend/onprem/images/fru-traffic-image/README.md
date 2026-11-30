# 附加 iperf3 的 UE 映像

在既有的 FreeRAN UE 基底上只附加 `/usr/local/bin/iperf3`(3.21,含計量時鐘補丁),不更動 UE/gNB 執行檔、啟動設定、指令、entrypoint、使用者與環境變數。此配方不在 `make` 內,參考部署的 UE 與接收端都改用[流量管理器映像](../../traffic_manager/README.md)。

| 項目 | 值 |
|---|---|
| 基底 | 已核可的 UE 基底映像,以 manifest digest 指定(`<base-digest>`) |
| 產出 | `docker.io/cityverse/free-ran-ue@<digest>`,記錄實際輸出的 digest |
| iperf 原始碼 | ESnet 3.21 tag 封存,SHA256 釘選在 `traffic_manager/iperf_build.py` |

基底必須已在節點的 `k8s.io` 映像快取中。本機的 CityVerse 基底不在 Docker Hub,新節點需先匯入原始基底封存。

## 建置

1. **建 iperf3**:需要 ESnet 3.21 封存。

```bash
python3 backend/onprem/traffic_manager/build.py --iperf3-source /absolute/iperf-3.21.tar.gz
```

2. **匯出基底**:從節點快取取得基底 OCI。

```bash
sudo ctr -n k8s.io images export --platform linux/amd64 --skip-manifest-json /absolute/ue-base.oci.tar \
  docker.io/cityverse/free-ran-ue@<base-digest>
```

3. **疊加 iperf3**:驗證基底每一層,並比對原始碼、兩個補丁與執行檔雜湊是否符合 iperf 建置收據。不匯入映像、不啟動 UE、不送流量。

```bash
python3 backend/onprem/images/fru-traffic-image/build.py \
  --base-oci /absolute/ue-base.oci.tar --base-sha256 "$(sha256sum /absolute/ue-base.oci.tar | cut -d' ' -f1)" \
  --iperf3 "$PWD/backend/onprem/traffic_manager/iperf3" \
  --iperf-build-receipt "$PWD/.tmp/traffic-manager-build/iperf3-build.json" \
  --output /absolute/new-ue-image-build
```

4. **匯入並標記**:在每個目標節點執行。

```bash
sudo ctr -n k8s.io images import --platform linux/amd64 --digests /absolute/new-ue-image-build/free-ran-ue-iperf.oci.tar
sudo ctr -n k8s.io images tag docker.io/cityverse/free-ran-ue:stageA-iperf-20261105 \
  docker.io/cityverse/free-ran-ue@<output-digest>
```

## 注意

- 不同的建置輸入或工具鏈路徑可能產生不同的 digest,請記錄實際輸出,不要把不同的 manifest 改標成支援的 digest。
- 檢查只確認 `iperf3 --version` 為 3.21 且支援 `--json-stream`、`--forceflush`、`--bidir`,不證明實際的計量時鐘、UE 連線、PDU、吞吐量或 SLA。
- 僅 gNB 的映像是另一個釘選,不可當作 UE 基底。
