# PCF OAM 候選映像(僅建置)

以官方 PCF commit `df6c0daacbc7fe5f610f19665e169f013eb05721` 套用已審查的 [OAM 補丁](../patches/pcf-oam-cors-handler.patch)(雜湊釘選於 `build.py`)重建。這是實驗性候選映像,不是上游新版本,也不證明原本不透明的執行檔來源。

## 建置

需要 WSL Ubuntu、Docker daemon 與官方原始碼。輸出目錄不可已存在,失敗時會保留編號的 stdout/stderr。

```bash
python3 backend/onprem/images/pcf-oam-image/build.py --source-repo /path/to/free5gc-pcf --output /path/to/new-output
```

| 步驟 | 內容 |
|---|---|
| 來源 | 封存精確 commit,不複製可變的工作樹,驗證並套用補丁 |
| 編譯 | Linux/amd64,以 digest 釘選的 Go 1.25.5 |
| 組裝 | 只把 `/free5gc/pcf` 複製到釘選的原始 runtime 映像,拒絕變更繼承的 Docker Config(標籤除外) |
| 煙霧測試 | 唯讀、移除所有 capability、無網路的 `--help`;從從未啟動的暫存容器取出執行檔 |
| 記錄 | `provenance.json`,含 `sourceCommit`、`patchSha256`、`image`、`imageConfigId`、`binarySha256`、`go version -m`、大小與耗時 |

本機標籤為 `docker.io/cityverse/pcf:df6c0daa-oam-be2dcaa1`。不推送、不匯入叢集、不部署。映像設定 digest 不是 registry 的 manifest digest。CLI 煙霧測試不代表 SBI/N5、原生政策或正式健康檢查成功。

## 已知偏離

| 項目 | 等級 | 說明 |
|---|---|---|
| 沿用原 UID、健康檢查、埠與指令 | warning | 需完全相容,不宣稱新的硬化;原生行為未測 |
| 使用原 runtime 而非 distroless | warning | 避免無關的 runtime 變更,繼承其未掃描的漏洞 |
| 建置期使用主機網路 | warning | 為繞過 WSL 橋接下載模組失敗;煙霧測試仍隔離、無密鑰掛載 |
| 未執行 Checkov 與 CVE 掃描 | warning | 沒有宣稱通過,部署前需補做 |
| 無外部 Dockerfile syntax frontend | info | 不需要進階語法,避免多一個可變的相依 |

OAM 回歸測試與 race 證據見補丁旁的本機報告,與映像煙霧測試分開。
