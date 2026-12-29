# AMF 映像

以 free5GC v4.3.1 對應的 `free5gc/amf` commit `c4da2f5652debb645bb9c665ce58c0dd546251d5` 建置。

| 補丁(依序套用) | 作用 |
|---|---|
| `amf-membership-v1.patch` | UE 成員同步、程序世代、修訂與 OAM 成員清單 |
| `amf-create-sm-context.patch` | 建立 SM context 時，若 HTTP/2 尚未送出請求就無法建立連線，僅針對指定連線錯誤重試一次 |

`GET /namf-oam/v1/ue-membership` 是唯讀的完整成員普查,不只是已註冊清單,也包含 SUPI 發布前的匿名 context 與未註冊 context。快照格式為 `cityverse.amf-membership/v1`,內容有 UUID 開機世代、單調修訂、UTC 觀測時間、存取與 PLMN 範圍、排序後的唯一 SUPI、成員與 context 數量、進行中數量。使用者必須以前後兩次未變的普查夾住獨立的 OAM 讀取,只靠空的已註冊清單不能證明不存在。

## 前置條件

| 項目 | 需求 |
|---|---|
| 工具 | Git、Python 3、Docker Buildx(`default` builder) |
| 執行期基底 | `free5gc/amf:v4.3.1`，由 Dockerfile 釘選映像 digest |

## 建置

在根目錄執行 `make images` 可建置所有映像。已備妥 AMF 輸入時可單獨執行 `make image-amf`，也可手動執行以下步驟。

1. **取得原始碼**

```bash
git clone https://github.com/free5gc/amf.git /tmp/cityverse-amf-source
```

2. **準備建置內容**，匯出固定 commit 並套用補丁。輸出目錄不可已存在。網路慢時可加 `--module-cache` 預填依賴。

```bash
python3 backend/onprem/images/amf-upstream-image/prepare.py \
  --source-repo /tmp/cityverse-amf-source --output /tmp/cityverse-amf-context
```

3. **建置映像**，標籤為 `cityverse/amf:c4da2f56-membership-v1-n1-id`。

```bash
python3 backend/onprem/images/amf-upstream-image/build.py --context /tmp/cityverse-amf-context
```

4. **匯出 OCI**，記錄 OCI manifest digest,和 Docker image ID 不同。

```bash
python3 backend/onprem/images/amf-upstream-image/export_oci.py \
  --image cityverse/amf:c4da2f56-membership-v1-n1-id --output /tmp/cityverse-amf-oci
```

## 驗證

- 建置時執行 consumer、context、GMM、設定與 NGAP 測試,包含 NRF 重複回覆後 AMF ID 必須保持的 HTTP/2 回歸測試。
- 成員、匿名身分、擁有者替換、並行普查與 HTTP 路由測試另以 Go race detector 執行。
- Go 與模組版本已固定,`go mod verify` 檢查下載的模組。
- 執行期由部署環境掛載憑證與設定，映像不含上游的範例私鑰。
- 建置不會匯入 Kubernetes、不改部署值,也不證明與已部署 NF 的實際互通。
