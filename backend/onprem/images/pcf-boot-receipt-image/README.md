# PCF 啟動憑據候選映像

重播固定的 free5GC PCF 原始碼 commit 與完整的 CityVerse 候選補丁。這是離線建置配方,不是部署指示,也不證明先前的 PCF、SMF 或 UPF 世代是空的。

## 重播

需要 WSL Ubuntu、Git、Python 3、Docker,以及執行中的 Buildx `docker-container` builder。輸出目錄不可已存在。

```bash
python3 backend/onprem/images/pcf-boot-receipt-image/replay.py \
  --output /path/to/new-output --builder cv5g-boot-receipt
```

腳本從官方 Git 取得精確 commit(或以 `--source-repo` 指定獨立來源),驗證補丁 SHA 後套用,執行 Go race 測試、重建執行檔、匯出 OCI 封存,並對照 `source.lock.json` 檢查執行檔、manifest 與 config。不載入映像到節點、不改 Kubernetes。建置期使用主機網路讓 Go 在 WSL 內下載模組,沒有執行期網路測試。

## 換行鎖定

參考 v3 候選是在 Windows Git checkout 建置:上游未修改的檔案為 CRLF,七個修改過的檔案為 LF。這些位元組會影響 Go 的 BuildID,所以重播明確鎖定換行配置。OCI manifest 與 config 與 v3 完全一致,外層 tar 的雜湊可能不同,因為封裝中繼資料是重新產生的。

## 憑據含義

此 PCF 產生的憑據綁定新的 Pod UID、程序開機世代與執行檔 SHA256,只主張「這個新程序的 UE、AF、BDT pools 在 SBI listener 啟動前為空」。更換 PCF 程序會失去前一個世代,任何例外重置的結論都必須另行隔離並驗證其餘 5GC。
