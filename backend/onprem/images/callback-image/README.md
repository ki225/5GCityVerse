# AF 回呼依賴映像

PCF 回呼服務的執行環境。以 Hypercorn 直接監聽 TCP 9082,同時接受 HTTP/1 的健康與管理請求,以及官方 PCF 的 HTTP/2 prior-knowledge 回呼。沒有轉送代理,應用會驗證實際的 TCP 來源是否為受信任的 PCF Pod IP。應用原始碼留在受稽核的 ConfigMap,密鑰與 SQLite journal 不會進入映像。

| 項目 | 說明 |
|---|---|
| 基底 | Python 3.11,以 digest 釘選 |
| 依賴 | 7 個 Python 套件,版本與 wheel SHA256 鎖在 `requirements.lock`,以 `--require-hashes` 安裝 |
| 執行 | 多階段建置,不含 wheel 快取,UID/GID 1337,以 exec 健康檢查探測 `/health` |
| 建置內容 | 以允許清單排除所有應用資料與密鑰 |
| 目前釘選 | `policy_callback.py` 的 `CALLBACK_IMAGE`(以 digest 釘選) |

## 建置與匯入

1. **建置**:在本目錄執行。

```bash
docker build --platform linux/amd64 -t cityverse/af-callback-deps:hypercorn-0.18.0 .
```

2. **匯入**:匯入專用核心節點的 `k8s.io` containerd 命名空間並驗證 OCI manifest digest,h2c 測試通過後才更新 `CALLBACK_IMAGE`。
3. **推出**:先在實體 UE 清理後停止受管的 helper,只更新 callback 的 ConfigMap 與 Deployment,保留 Secret、PV/PVC 與 journal,核對來源雜湊與健康狀態後再重啟 helper。

## 注意

- 映像沒有發布到 Docker Hub,必須預先載入;重新建置可能產生不同的 digest,不要使用只有標籤的部署,也不要假設新 digest 等於目前的釘選。
- 掃描未完成:Checkov 與映像 CVE 掃描沒有跑完,不宣稱無漏洞,升級到正式環境前需補掃。此產物僅限專用測試環境。
- h2c 健康檢查成功不證明收到官方回呼,也不解決未知的政策擁有權紀錄。
