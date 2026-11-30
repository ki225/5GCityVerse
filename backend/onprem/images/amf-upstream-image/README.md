# AMF 映像

建置官方 `free5gc/amf` commit `d2020abc0a0853907ffe635ae4d1749400f07b0f`(含 PR #242 的 NRF 心跳與穩定實例 ID 修正),這是專案快照,不是官方版本。

| 補丁(依序套用) | 作用 |
|---|---|
| `amf-stale-context-map.patch` | SUPI 擁有者以 `CompareAndDelete` 移除 |
| `amf-membership-v1.patch` | UE 成員同步、程序世代、修訂與 OAM 成員清單 |
| `amf-oam-empty-array.patch` | 空的已註冊 UE 清單序列化為 `[]`([PR #323](https://github.com/free5gc/amf/pull/323)) |

`GET /namf-oam/v1/ue-membership` 是唯讀的完整成員普查,不只是已註冊清單,也包含 SUPI 發布前的匿名 context 與未註冊 context。快照格式為 `cityverse.amf-membership/v1`,內容有 UUID 開機世代、單調修訂、UTC 觀測時間、存取與 PLMN 範圍、排序後的唯一 SUPI、成員與 context 數量、進行中數量。使用者必須以前後兩次未變的普查夾住獨立的 OAM 讀取,只靠空的已註冊清單不能證明不存在。

## 前置條件

| 項目 | 需求 |
|---|---|
| 工具 | Git、Python 3、Docker Buildx(`default` builder) |
| 本機基底映像 | `cityverse/amf:02675d94-cas-34ccdeeb`,`build.py` 內釘選其 image ID,不符會拒絕建置 |

## 建置

一般用根目錄的 `make image-amf`。單獨執行如下。

1. **取得原始碼**

```bash
git clone https://github.com/free5gc/amf.git /tmp/cityverse-amf-source
```

2. **準備建置內容**:匯出固定 commit 並套用補丁。輸出目錄不可已存在。網路慢時可加 `--module-cache` 預填依賴。

```bash
python3 backend/onprem/images/amf-upstream-image/prepare.py \
  --source-repo /tmp/cityverse-amf-source --output /tmp/cityverse-amf-context
```

3. **建置映像**:標籤為 `cityverse/amf:d2020abc-cas-membership-v1-oam-array`。

```bash
python3 backend/onprem/images/amf-upstream-image/build.py --context /tmp/cityverse-amf-context
```

4. **匯出 OCI**:會印出 OCI manifest digest,和 Docker image ID 不同。

```bash
python3 backend/onprem/images/amf-upstream-image/export_oci.py \
  --image cityverse/amf:d2020abc-cas-membership-v1-oam-array --output /tmp/cityverse-amf-oci
```

## 驗證

- 建置時執行 consumer、context、GMM、設定與 NGAP 測試,包含 NRF 重複回覆後 AMF ID 必須保持的 HTTP/2 回歸測試。
- 成員、匿名身分、擁有者替換、並行普查與 HTTP 路由測試另以 Go race detector 執行。
- Go 與模組版本已固定,`go mod verify` 檢查下載的模組。
- 執行期沿用既有映像的指令、UID、憑證與健康檢查,不改變硬化設定。
- 建置不會匯入 Kubernetes、不改部署值,也不證明與已部署 NF 的實際互通。
