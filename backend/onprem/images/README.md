# images

B1 已刪除 12 個未被建置流程使用的 patch。清單見 [commit 70fc3bac](https://github.com/ki225/5GCityVerse/commit/70fc3bac)。

## 介面與檔案盤點

以下路徑以 `backend/onprem/images/` 為根。建置、封裝與測試腳本本身無 HTTP 入站。表中的入站介面來自映像啟動的應用程式或套用修補後的執行期。SDK 外呼以補丁中的操作名稱標示。

| API route 或主要程式介面 | 參數 | 作用 |
| --- | --- | --- |
| 入站 `GET /namf-oam/v1/ue-membership` | 無 | 讀取 AMF 成員快照，含尚未發布 SUPI 與未註冊的 UE context，並回傳程序世代及成員修訂。 |
| 入站 `GET /api/gnb/ue-membership` | 無 | 讀取 gNB 成員快照，包含程序世代及成員修訂。 |
| 入站 `GET /v1/status`（UE 管理 socket） | 無 | 查詢常駐 UE 的管理狀態。 |
| 入站 `POST /v1/activate`（UE 管理 socket） | 服務組合 `dnn`、`sst`、`sd` | 啟用已授權的服務。常駐 UE 可先完成 NAS 註冊，再受理 PDU session 啟用。 |
| 入站 `GET /nsmf-oam/v1/sm-contexts` | 無 body | 回傳 SMF v2 原子成員及欄位快照，與新 census 共用程序啟動身分及 pool 修訂。 |
| 入站 `GET /nsmf-oam/v1/session-active-inventory`、`GET /nsmf-oam/v1/upf-control-capability`、`GET /nsmf-oam/v1/session-qer-capability` | 無 body | 分別查詢活動 session、UPF 控制能力與 QER 能力。 |
| 入站 `POST /nsmf-oam/v1/upf-control/read` | targetId | 查詢單一 UPF 狀態。 |
| 入站 `POST /nsmf-oam/v1/upf-control/register`、`POST /nsmf-oam/v1/upf-control/selection`、`POST /nsmf-oam/v1/upf-control/unregister` | targetId、ownerId、operationId、expectedVersion；註冊含 node、linkTo，選擇含 accepting | 登錄 UPF、切換接納、移除 UPF。 |
| 入站 `POST /nsmf-oam/v1/session-admissions` | networkScope、supi、pduSessionId、nonce、ownerId、operationId、expectedVersion、targetUpfId、validFrom、validUntil | 登記指定 UE 的限時 session 准入。 |
| 入站 `GET /nsmf-oam/v1/session-admissions/:nonce`、`POST /nsmf-oam/v1/session-admissions/:nonce/release` | 路徑 nonce；釋放另帶 ownerId、operationId、expectedVersion | 讀取與釋放指定准入紀錄。 |
| 入站 `POST /nsmf-oam/v1/session-qer-inventory`、`POST /nsmf-oam/v1/session-qer-actuation` | 讀取含 session_keys；變更含 identity、ratesKbps、ownerId、operationId、expectedVersion、phase | 讀取指定 session 的 QER 或依版本變更速率。 |
| 入站 `POST /nsmf-oam/v1/qer-actuation` | smContextRef、supi、dnn、sst、sd、uplinkMbrKbps、downlinkMbrKbps | 依工作階段調整 QER 上下行速率。 |
| 入站 `GET /health`（callback TCP 9082） | 無 | 供容器健康檢查。Callback 應用另接收 HTTP/1 管理請求與 PCF 的 HTTP/2 prior-knowledge callback，完整的路徑與欄位見 [API 獨立服務表](../api/README.md#獨立服務)。 |
| 入站 PCF `/oam` 路由群組 | 依既有 OAM 操作 | PCF 修補沿用既有 OAM handler；`GET /missing-supi` 是測試註冊的路徑。 |
| 外呼 `GET http://127.0.0.1:9082/health` | HTTP timeout 2 秒 | callback 容器透過 Docker exec healthcheck 探測本機應用程式。 |
| 外呼 `GET` UDM SDM（`GetSmData`） | SUPI、SM 訂閱查詢條件 | SMF 讀取 SM 訂閱資料，對符合條件的傳輸失敗做有限重試。 |
| 外呼 `GET` UDR authentication subscription（完整路徑未列出） | SUPI | UDM 讀取驗證訂閱，處理指定的連線建立失敗。 |
| 內部 `amf-upstream-image/prepare.py::main()`、`build.py::main()`、`export_oci.py::main()` | prepare 需要 `--source-repo`、`--output`，選用 `--module-cache`；build 需要 `--context`；export 需要 `--image`、`--output` | 匯出固定 AMF 原始碼並套補丁、核對本機 runtime base 後建置映像、將本機 Docker 映像匯出成 OCI layout。 |
| 內部 `fru-gnb-image/build.py::main()`、`fru-registration-image-v1/build.py::main()` | 兩套配方均使用 `--source-repo`、`--base-oci`、`--base-sha256`、`--go`、`--module-cache`、`--output` | 分別建置多切片 gNB 與註冊生命週期版本，執行能力檢查並產出 OCI 封存檔。兩份配方均有 `sha(path)` 校驗檔案。 |
| 內部 `capability_checks.py::check_binary(binary, source, output)`、`fru-gnb-image/capability_checks.py::list_fixture(original, items)` | 執行檔、來源目錄、輸出目錄；原始 YAML 與切片清單 | gNB 與註冊配方各自執行離線 CLI 檢查。gNB fixture helper 要求恰好匹配一個原始單切片區段。 |
| 內部 `ue-managed`、`ue-control status` | `ue-managed` 要求 `--config`、`--socket`、三個明確的註冊／控制／停止 timeout，可加 `--validate-config`；`status` 使用 `--socket`、`--timeout-ms` | 啟動或離線驗證常駐 UE，並透過管理 socket 查詢狀態。 |
| 內部 `fru-traffic-image/build.py::main()`、`validate_binary_receipt(binary, receipt)` | `--base-oci`、`--base-sha256`、`--iperf3`、`--iperf-build-receipt`、`--output` | 核對 iperf 建置憑據與精確 UE 基底，將 iperf 疊加至 OCI 產物。 |
| 內部 `oci_overlay.py::package(mode, config)` | 封裝模式、基底與產物設定 | 在指定 OCI 基底上疊加執行檔，產出封裝與 digest 憑據。 |
| 內部 `oci_overlay.py` 的 `digest`、`stable`、`archive_entries`、`blob`、`add` | 位元組、物件、封存路徑、OCI descriptor、tar 項目 | 提供雜湊、穩定序列化、封存讀取、blob 讀取與 tar 寫入。 |
| 內部 `pcf-boot-receipt-image/replay.py::main()`、`verify_oci(archive)` | `--output`、`--builder`、選用 `--source-repo`；OCI 封存檔 | 重播固定 PCF 來源與修補，執行測試並比對執行檔、OCI manifest 及 config。 |
| 內部 `pcf-oam-image/build.py::main()` | `--source-repo`、`--output` | 驗證來源與修補、建置 PCF OAM 候選映像並保存離線 CLI smoke test 與 provenance。 |
| 內部 `managedQosEnabled()`、`startManagedQos()` | `CITYVERSE_MANAGED_QOS_SOCKET`、`CITYVERSE_MANAGED_QOS_LOCK`；管理請求及已開啟的鎖描述符 | 依環境啟用 SMF 本機管理 socket。啟用時，兩個 HTTP QER handler 回傳 `403`。 |

### 檔案盤點

| 相對路徑 | 用途 |
| --- | --- |
| `amf-upstream-image/build.py` | 以精確 Docker image ID 核對本機 runtime base，建置 AMF 映像。 |
| `amf-upstream-image/Dockerfile` | 驗證 Go 模組、執行回歸測試並編譯 AMF，將執行檔與建置資訊放入既有 runtime base。 |
| `amf-upstream-image/Dockerfile.dockerignore` | 限制建置 context，納入來源、模組下載快取及來源憑據，排除來源根目錄的 Git 中繼資料。 |
| `amf-upstream-image/export_oci.py` | 將本機 Docker 映像轉成 OCI layout，建立以 SHA-256 定址的 blobs。 |
| `amf-upstream-image/prepare.py` | 匯出固定 AMF commit 並套用固定雜湊的 CityVerse 補丁。 |
| `amf-upstream-image/README.md` | 說明 AMF 來源、補丁、建置條件及成員快照的判讀界線。 |
| `callback-image/.dockerignore` | 建置 context 僅納入 Dockerfile 與依賴鎖檔。 |
| `callback-image/Dockerfile` | 安裝鎖定依賴，以非 root 身分啟動掛載的 callback 應用並探測 `/health`。 |
| `callback-image/README.md` | 說明 HTTP/1、h2c、TCP peer 驗證、映像建置與歷史驗證範圍。 |
| `callback-image/requirements.lock` | 鎖定七個 Python 依賴版本與 wheel SHA-256。 |
| `fru-gnb-image/build.py` | 依固定 FreeRAN 來源與 OCI 基底建置含多切片 NG Setup 的 gNB。 |
| `fru-gnb-image/capability_checks.py` | 產生切片 fixture 並執行 gNB 離線能力檢查。 |
| `fru-gnb-image/README.md` | 定義 `gnb.snssaiList`、單切片相容行為與離線建置條件。 |
| `fru-registration-image-v1/build.py` | 獨立建置具常駐 UE 註冊、成員盤點、切片授權與服務小區識別的版本。 |
| `fru-registration-image-v1/capability_checks.py` | 用實際執行檔驗證管理式 UE 設定與控制 CLI 行為。 |
| `fru-registration-image-v1/README.md` | 定義 registration-only CLI、授權服務與 Allowed NSSAI 契約，以及服務小區識別。 |
| `fru-traffic-image/build.py` | 驗證固定 UE 基底與 iperf 建置憑據，產生僅附加 iperf 的 OCI 產物。 |
| `fru-traffic-image/README.md` | 說明 iperf 來源、基底封存、建置憑據與 runtime 保留範圍。 |
| `oci_overlay.py` | 提供 OCI 封存與 blob 處理，以及在固定基底上封裝執行檔的共用邏輯。 |
| `patches/amf-membership-v1.patch` | 加入 AMF 成員同步、程序世代、修訂及 OAM census。 |
| `patches/amf-oam-empty-array.patch` | 使空的已註冊 UE 清單序列化為 JSON `[]`，並附回歸測試。 |
| `patches/amf-stale-context-map.md` | 說明 SUPI map 移除修正的來源、重現步驟及生命週期限制。 |
| `patches/amf-stale-context-map.patch` | 改用 `CompareAndDelete` 移除 SUPI 對應，並加入回歸測試。 |
| `patches/fru-gnb-initial-nas-length.patch` | 以專用讀取函式處理 UE 初始 NAS 與實際讀取長度。 |
| `patches/fru-gnb-ngap-id-guard.patch` | 修正 gNB 清理與 RAN UE ID 釋放順序，涵蓋 NGAP ID 防護。 |
| `patches/fru-gnb-pdu-timeout.patch` | 從 N1 連線時間計算 PDU session 建立的完成期限。 |
| `patches/fru-gnb-service-slices.patch` | 新增多切片設定、驗證與 NG Setup 切片清單。 |
| `patches/fru-gnb-serving-cell.patch` | 驗證 gNB ID 長度，並用設定的 gNB ID 組成 NGAP 服務小區身分。 |
| `patches/fru-gnb-uplink-order.patch` | 加入有序的 gNB 上行處理、工作等待及丟棄計數。 |
| `patches/fru-membership-v1.patch` | 將 gNB 成員變動納入同步管理並提供 census 路由。 |
| `patches/fru-registration-nssai-v1.patch` | 依授權服務組成 Requested NSSAI，並驗證註冊回應的 Allowed NSSAI。 |
| `patches/fru-registration-v1.patch` | 新增常駐管理式 UE、註冊與 PDU 啟用分離，以及本機控制介面。 |
| `patches/pcf-oam-cors-handler.md` | 記錄 PCF OAM middleware 問題、修補範圍及回歸測試流程。 |
| `patches/pcf-oam-cors-handler.patch` | 移除逐請求的 CORS middleware 註冊，保留既有回應 header 設定。 |
| `patches/README.md` | 說明主要 NF 修補的來源釘選、套用順序及歷史驗證。 |
| `patches/udm-udr-auth-get-retry.patch` | 為 UDM 的 UDR authentication subscription GET 加入有限連線重試。 |
| `pcf-boot-receipt-image/README.md` | 說明 PCF 啟動憑據重播、換行鎖定及證據適用範圍。 |
| `pcf-boot-receipt-image/replay.py` | 重播固定來源與補丁，執行 Go 測試、建置並驗證 OCI。 |
| `pcf-boot-receipt-image/source.lock.json` | 鎖定來源、補丁、換行方式、基底及預期產物雜湊。 |
| `pcf-boot-receipt-image/source.patch` | 封裝 PCF 啟動憑據、建置檔與 OAM CORS 回歸相關變更。 |
| `pcf-oam-image/build.py` | 驗證並建置本機 PCF OAM 候選映像，收集 lint、CLI smoke test 與來源證據。 |
| `pcf-oam-image/Dockerfile` | 編譯修補後的 PCF，將執行檔置入固定 runtime base。 |
| `pcf-oam-image/Dockerfile.dockerignore` | 限制建置 context 為配方與準備後來源，排除 Git 中繼資料。 |
| `pcf-oam-image/README.md` | 說明候選映像重現、runtime Config 相容性與驗證範圍。 |
| `smf-image/.dockerignore` | 允許指定上游 tar、補丁及 managed Go 來源進入建置 context。 |
| `smf-image/Dockerfile` | 校驗上游 tar，依序套用補丁，執行序列測試及路徑快取競態回歸。 |
| `smf-image/managed/managed_qos.go` | 啟用本機 managed QoS socket，檢查 socket、鎖路徑與傳入鎖。 |
| `smf-image/managed/managed_qos_test.go` | 測試僅接受指定的 host lock，並涵蓋外部檔案描述符案例。 |
| `smf-image/patches/managed-qos.patch` | 在建立 OAM 路由時啟動 socket，啟用後禁止兩個 HTTP QER 寫入 handler。 |
| `smf-image/patches/no-operation-token.patch` | 移除本機 OAM 操作 token 的檢查。 |
| `smf-image/patches/onprem-deployed-baseline.patch` | 重建 on-prem SMF 基線，含 SM context 發布順序、既有盤點、SUPI QER 及 SDM GET 重試。 |
| `smf-image/patches/path-cache-concurrency.patch` | 加入路徑快取鎖及競態回歸，協調讀取與填充。 |
| `smf-image/patches/session-ambr-authorization.patch` | 將授權 AMBR 與 session rule ID 納入 session QER 檢視及授權處理。 |
| `smf-image/patches/session-qer-actuator.patch` | 新增精確 session QER、session census、准入及 UPF 管理。 |
| `smf-image/SESSION_INTENT_NATIVE.md` | 說明 native session／UPF 控制介面、既有 inventory 契約與 managed QoS 鎖交接。 |
| `smf-image/upstream/smf-2232d2992f204207e58830ac8ee55bf0cd832f92.tar` | 供 Dockerfile 以 SHA-256 校驗後解包的固定 SMF 上游原始碼。 |
| `ueransim-device-image/cityverse-rls-monotonic.patch` | 加入單調時鐘，讓相對 RLS 協定期限免受系統時間調整影響。 |
| `ueransim-device-image/Dockerfile` | 從同一 UERANSIM 來源樹建置 `nr-gnb`、`nr-ue`、`nr-cli`，並封裝 SCTP 與網路工具。 |
| `ueransim-device-image/README.md` | 說明建置 context、來源及產物驗證，以及歷史映像檢查紀錄。 |

### 已確認的邊界

- AMF 成員快照的鎖涵蓋身分發布與成員變更。可變的註冊／session 狀態須獨立讀取，並以前後一致的 census 修訂夾住讀取。已註冊 UE 清單回傳 `[]` 時，仍無法據此判定成員缺席。`amf-upstream-image/README.md:17–27`、`patches/amf-oam-empty-array.patch` 的目標 `internal/sbi/processor/oam.go:54`。
- SMF 的本機 OAM token 檢查已移除，管理操作仍倚賴各自的請求驗證。啟用 managed QoS 時，修補明確回絕兩個 HTTP QER 寫入 handler，其餘管理介面仍須按各自的控制邊界判讀。`smf-image/SESSION_INTENT_NATIVE.md:5`、`smf-image/patches/managed-qos.patch` 的目標 `internal/sbi/api_oam.go:65`、`internal/sbi/api_session_qer.go:6`。
- PCF 啟動憑據只證明新程序在 SBI listener 啟動前的 UE、AF、BDT pools 為空。前一程序世代與其他 5GC 元件須另行驗證。`pcf-boot-receipt-image/source.lock.json:21`。
