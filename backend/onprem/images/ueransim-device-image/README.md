# UERANSIM 裝置映像

Dockerfile 從同一份原始碼建置 `nr-gnb`、`nr-ue`、`nr-cli`,並封裝觀測所需的 SCTP、IP/TUN 檢查與 ping 工具。兩個階段都使用既有的、不可變的 Python runtime 基底。此映像不在參考部署內。

| 項目 | 說明 |
|---|---|
| 建置 context | 必須是稽核過的 UERANSIM checkout(commit `1d1e154f869260b5e98f6905827b1bd9b8663afc`),不是 CityVerse repo |
| 補丁 | `cityverse-rls-monotonic.patch` 加入單調時鐘,讓相對 RLS 協定期限不受系統時間調整影響 |
| 建置參數 | `SOURCE_REVISION`(commit)與 `SOURCE_TREE_SHA256`(原始碼樹雜湊) |

## 建置

1. **確認來源**:checkout 必須乾淨且只含已追蹤檔案,並記錄原始碼檔案清單與樹雜湊。
2. **建置**:以該 checkout 為 context,傳入 `SOURCE_REVISION` 與 `SOURCE_TREE_SHA256`。
3. **記錄**:取得映像 digest,並從映像取出三個執行檔記錄 SHA-256。
4. **使用**:把該 digest 填入 `DeviceDriverProfile` 與隔離的 RAN 規格。尚未建置的來源 profile 不是佈建證據。

`nr-ue`、`nr-gnb`、`nr-cli` 的執行檔與動態函式庫以停用網路的檢查容器核對,未執行 UE 或 gNB 的 main。實際的無線、PDU 與流量佈建需另行校準,映像匯入不代表就緒。
