# 多切片 gNB 映像

以 free-ran-ue commit `f5f7848585d69dabe2e2023de388833bb80e6581` 建置,NG Setup 帶有真實的多切片清單。這是僅限 gNB 的產物,不可用於 UE Pod。參考部署改用 [fru-registration-image-v1](../fru-registration-image-v1/README.md) 的配對,本配方供單獨驗證與 `images.yaml` 的 `gnb` 角色使用。

## 設定

```yaml
gnb:
  snssaiList:
    - {sst: "1", sd: "000001"}
    - {sst: "2", sd: "000002"}
    - {sst: "3", sd: "000003"}
```

| 規則 | 說明 |
|---|---|
| 數量 | 1–1024 個不重複項目 |
| SST | 0–255 的十進位字串 |
| SD | 剛好六位十六進位;不支援無 SD(是此 adapter 的限制,不是 3GPP 的禁止) |
| 正規化 | 先去除 SST 前導零並將 SD 轉小寫,再檢查重複 |
| 拒絕 | 空清單、null、同時出現單數與清單的鍵、重複或未知的 YAML 鍵 |
| 舊設定 | `gnb.snssai` 會明確遷移為單一項目清單並記錄棄用警告 |

多切片不代表多個 PLMN、追蹤區、UE session,也不代表實際的切片准入成功。

## 建置

需要 Linux amd64、Python 3、Git、Go 1.25.5 與其模組快取、含固定 commit 的原始碼,以及已快取的基底 OCI(manifest digest 釘選於 `build.py`)。輸出目錄不可已存在。

```bash
python3 backend/onprem/images/fru-gnb-image/build.py \
  --source-repo /path/to/free-ran-ue --base-oci /path/to/gnb-base.oci.tar \
  --base-sha256 <approved-archive-checksum> \
  --go /path/to/go1.25.5/bin/go --module-cache /path/to/go/pkg/mod \
  --output /path/to/new-output-directory
```

建置依序套用固定雜湊的補丁:NGAP ID 防護、初始 NAS 讀取長度、PDU 完成期限、上行順序、服務切片。基底的層與設定會驗證並保留,取代執行檔不會繼承未列出的歷史修正。

驗證含模組檢查、Go 的 gNB 與模型測試、YAML 經上游驗證到 NGAP 編解碼(1、3、1024 個切片)、錯誤設定案例,以及實際執行檔的離線 CLI:

```bash
/path/to/free-ran-ue gnb --validate-config --config /path/to/gnb.yaml
```

CLI 不開網路 socket,只驗證設定處理,不代表實際的 NG Setup。

## 產出

`free-ran-ue-service-slices.oci.tar`、`build-receipt.json`(固定 manifest、執行檔、原始碼、補丁鏈與配方雜湊,並含 `capabilities`、`testsPassed`、`imported: false`、`deployed: false`)、測試與建置日誌。請使用收據中的實際 manifest digest,不要把無關映像別名成該 digest。

## 未涵蓋

- 上游 UE 的 `Ue.Start` 註冊後仍會無條件建立 PDU,且 gNB 的 PDU 完成補丁預期在 N1 接受後 40 秒內完成;僅註冊需要 UE 與 gNB 協調修改,見註冊映像。
- 不涵蓋 session-preserving HA 與實機註冊、PDU、流量驗證。
