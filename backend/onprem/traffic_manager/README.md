# 流量管理器

每個 UE 與 N6 Pod 的 `traffic` 容器內以 PID 1 執行一個 Go manager,管理 iperf3 流量與應用回聲探測。由根目錄 `make image-traffic` 建置參考映像。

```text
Python transport → 持久 HTTP 連線 → Go manager → 固定的 Bash worker → iperf3
```

- 身分、detached 狀態與全域 iperf3 缺席檢查直接讀 procfs 與狀態檔,不啟動子行程。
- 1–49 個 UE 的批次與較大的 detached 路徑都經由 manager;其他動作沿用既有 worker 腳本、持久保留、期限、共同的放行 epoch、封存結果與精確的程序與 socket 清理。
- 每個 Pod 以 downward API 取得身分。本機 HTTP 端點不需管理憑證,但保留每個指令的擁有權、界限與 token 鎖,端點只供受信任的本機網路使用。
- 後端對每個 Pod 容器 epoch 重用三條連線:讀取、短寫入與長批次 worker,長 worker 有獨立的准入名額。失敗的指令會丟棄連線,不自動重送,也不改走 exec。

## Pod 內 HTTP API

預設 manager 監聽 TCP 9084。以 `--application-echo :PORT` 啟動的接收端在指定埠同時提供 TCP cohort API 與 UDP echo。

| 服務 | Method / route | 參數 | 作用 |
|---|---|---|---|
| manager | `GET /healthz` | 無 | 回傳純文字 `ok` |
| manager | `POST /v1/control` | JSON:`mode`、`action`、`podUid`、`timeout`(秒)、`encoded`、`epoch`(省略為 0) | 驗證工作請求與 Pod 身分,讀取狀態或執行流量控制 |
| application echo | `POST /v1/cohort/open` | `cohortId`(32 位十六進位)、`expectedPackets`(2–1000) | 建立 15 秒有效的接收批次,綁定呼叫來源 IP |
| application echo | `POST /v1/cohort/close` | 同一 `cohortId` 與 `expectedPackets`,來源 IP 須相同 | 關閉批次並回傳接收序號、時間與重複數 |

| control 模式 | action | 說明 |
|---|---|---|
| 預設(省略 `mode`) | `identity`、`absence`、`census` | 帶內嵌 worker 的 `scriptSha256`,`encoded="-"`、`epoch=0`,timeout 上限 10 秒;查詢 boot/netns、iperf3 是否存在、原生程序與工作清冊 |
| 預設 | `capability`、`start`、`status`、`release`、`collect`、`cancel` | 同帶 `scriptSha256`,`encoded` 為 base64 的 detached reservation(v1/v2);只有 `release` 使用正數 epoch |
| `batch` | `server`、`client`、`ready`、`client_ready`、`release`、`cancel`、`status` | `scriptSha256` 選批次 worker,另帶 `token`(32 位小寫十六進位)與 base64 工作內容,timeout 上限 52 秒 |
| `continuous` | `start`、`status`、`read`、`stop`、`probe` | `encoded` 為 base64 的 `cityverse.continuous/v1` reservation;`read` 的 epoch 是讀取游標,其餘為 0;不帶 token 與 `scriptSha256`,timeout 上限 10 秒 |

`probe` 另帶 `probe` 物件(`port`、`count`、`intervalMs`、`responseTimeoutMs`、`lateGraceMs`)與必填的 `probeBinding`(64 位十六進位的本輪識別),結果原樣帶回;非 probe 操作帶這兩欄會被拒絕。

manager 啟動時對內嵌的 `legacy.sh` 與 `tuned.sh` 計算 SHA-256,分別對應 detached reservation v1 與 v2。

## 檔案

| 檔案 | 職責 |
|---|---|
| `main.go` | manager 入口、請求驗證、worker 調度、連續流量生命週期、程序清冊與控制狀態 |
| `closed_gc.go` | 已關閉工作的保留條件與舊資料清理 |
| `application_probe.go`、`application_echo_cohort.go` | UDP 探測、統計與 echo 服務;接收批次與 TCP 開關批次協定 |
| `build.py`、`iperf_build.py`、`worker_scripts.py` | 匯出 worker 腳本供 Go embed、iperf3 建置與雜湊 |
| `Dockerfile`、`go.mod` | 映像組裝(預設 target 使用 stock iperf3)與 Go 模組 |
| `patches/` | iperf3 3.21 的計量時鐘與單一 UDP listener 補丁 |
| `scripts/` | `build.py` 匯出的 detached、批次、分片與 free-ran 變體腳本 |
| `*_test.go` | 單元測試:探測、清冊、連續工作、控制 fence、唯讀觀測與程序版本 |

## 建置

一般用根目錄的 `make image-traffic`。需要 Linux amd64、Go、gcc、make、autotools、靜態 libc 開發檔、Docker BuildKit,以及 ESnet 3.21 原始碼封存(`https://codeload.github.com/esnet/iperf/tar.gz/refs/tags/3.21`,SHA256 已釘選在 builder)。

1. **匯出 worker 並編譯**:靜態 Linux amd64 執行檔,不下載 Go 依賴。

```bash
python backend/onprem/traffic_manager/build.py --iperf3-source /path/to/iperf-3.21.tar.gz
```

2. **建映像**:`udp-single-listener` target 套用兩個 iperf3 補丁,UE 與接收端都需要。

```bash
docker build --network=none --platform linux/amd64 --target udp-single-listener \
  -t cityverse/traffic-manager:reference backend/onprem/traffic_manager
```

3. **確認內容**

```bash
docker run --rm --user 1000:1000 --read-only --entrypoint sh cityverse/traffic-manager:reference -ec \
  'test -x /usr/local/bin/cityverse-traffic-manager && test "$(command -v iperf3)" = /usr/local/bin/iperf3 && iperf3 --version'
```

4. **匯出 OCI 封存**:部署以 OCI **manifest digest** 為準,不是 Docker 的 image ID。

```bash
python backend/onprem/images/amf-upstream-image/export_oci.py --image cityverse/traffic-manager:reference --output /path/to/layout
tar -C /path/to/layout -cf traffic-manager.oci.tar oci-layout index.json blobs
```

- 建置收據(含補丁與執行檔雜湊)在 `.tmp/traffic-manager-build/iperf3-build.json`。
- `build-images.py values` 會讀封存的實際 digest 並印出匯入指令,UE sidecar 與應用的 client/server profile 都綁定同一個 digest;在新節點用本機重建的封存即可,digest 可以不同。
- 映像用 `IfNotPresent`,不假設已發布到遠端。
- 預設 Docker target 保留 stock iperf3。

測試:匯出 worker 後在本目錄執行 `go test ./...`(Linux)。

## iperf 計量時鐘

兩個 iperf3 補丁:

| 補丁 | 作用 |
|---|---|
| `iperf3-3.21-single-udp-listener.patch` | 單一單向 UDP 串流接受最後一個對端後,上游會綁定一個隨即被關閉的替換 listener;補丁改為複製既有的已連線描述符來關閉,串流 socket、對端、cookie、緩衝與計量不變,多串流與 `--bidir` 維持上游路徑,以減少 WSL mirrored networking 攔截的呼叫 |
| `iperf3-3.21-accounting-clock.patch` | 單一單向、無 omit 的 UDP 串流,JSON 的 `start.accounting_timestamp` 加入 `CLOCK_BOOTTIME` 微秒讀數,不改 socket、計時器或計數 |

後端用這個起點、本機計量時長與收集器的開機時鐘,在同一次 Linux 開機內核對共同區間與新鮮度,不受牆上時鐘調整影響;UTC 只用於顯示,連線建立與程序收尾不算計量起點。沒有此欄位的舊執行檔採保守估計,格式錯誤的欄位不會退回舊路徑。

## 應用回聲探測

同一個 manager 以 `--application-echo :PORT` 作為應用 Pod 的 sidecar,就緒檢查為 `--application-echo-check 127.0.0.1:PORT`。接收端範本由 `runtime/resources/applications.py` 驗證其 `application_probe`:

| 欄位 | 範圍 |
|---|---|
| `port` | 探測埠 |
| `count` | 2–1000 |
| `intervalMs` | 5–200 |
| `responseTimeoutMs` | 10–1000 |
| `lateGraceMs` | 0–1000 |

探測映像必須是由目前原始碼建置、以 manifest digest 指定的映像,既有映像不會自動具備此能力。

| 量測 | 說明 |
|---|---|
| `udp-application-echo-roundtrip-v1` | 依每個請求的回應期限計算 RTT 與遺失;逾期的唯一回覆仍算遺失,重複回覆不降低遺失 |
| `udp-application-echo-forward-closed-cohort-v1` | 比對實際送出的序號批次與接收端到明確關閉前觀察到的唯一封包;接收端時間戳有自己的時鐘域,不做收發兩端時間相減 |

- 兩者都是應用端點的主動探測,不是 iperf 工作負載的封包遺失。
- 探測綁定 UE 工作負載租約提供的應用位址與精確的 UE 來源 IP/TUN(UDP 與 TCP cohort 都是),不重啟任何工作負載。
- 第一次選定量測後,既有的受管工作負載讀取器會在決策輪之間持續取樣,每個租約的記憶體緩衝最多 12000 個已送序號(`12000 // count` 個已關閉批次,上限 128)。
- 每個探測請求帶呼叫端目前的輪次綁定 `probeBinding`,結果回傳並由呼叫端核對。保留的收據包含驗證過的摘要與序號時間線(`sentAt`、接收端 `receivedAt`),時間線只保留給持續性連線的需求,其他探測視窗存摘要與 `evidenceRef`;收據也記錄實際視窗、取樣器世代、嘗試序號與保留下限,失敗的嘗試仍可見。
- 寬限、控制與讀取時間以及批次之間未送出的空檔,不會被當成連續送出的流量。停止工作負載租約即停止取樣。緩衝遺失、程序重啟、解析度不足或未設定 listener 都不能證明連線連續。

| 狀態碼 | 意義 |
|---|---|
| `application-echo-not-configured`、`application-route-not-configured`、`managed-probe-not-configured` | 缺少設定 |
| `application-probe-unavailable` | 原生傳輸或 listener 實際失敗 |

迴路測試只驗證生產端協定與轉接,正式的 N6/TUN 可達性、映像安裝與 QoS 或連線連續性效果需實機驗證。
