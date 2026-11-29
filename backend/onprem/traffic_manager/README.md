# Persistent traffic manager

## Pod 內 HTTP API

下表的 4 個路由分屬兩種啟動模式。預設 manager 監聽 TCP 9084。以 `--application-echo :PORT` 啟動的接收端在指定埠同時提供 TCP cohort API 與 UDP echo。兩者都由 Pod 內的二進位程式提供。

| 服務 | Method / route | 參數 | 作用 |
| --- | --- | --- | --- |
| manager | `GET /healthz` | 無 | 回傳純文字 `ok`，確認 HTTP 程序可回應。 |
| manager | `POST /v1/control` | JSON，依下表選擇 `mode` 與 `action`。共同欄位為 `podUid`、`timeout`（秒）、`encoded` 與 `epoch`（省略為 0）。 | 驗證工作請求與 Pod 身分，依工作模式讀取狀態或執行流量控制，回傳文字結果。 |
| application echo | `POST /v1/cohort/open` | JSON，`cohortId`（32 位十六進位字串）、`expectedPackets`（2–1000）。 | 建立有效期 15 秒的接收批次，綁定呼叫來源 IP，回傳批次資料。 |
| application echo | `POST /v1/cohort/close` | JSON，同一 `cohortId`、`expectedPackets`，來源 IP 須與 open 相同。 | 關閉批次並回傳接收序號、接收時間與重複數，供傳送端對帳。 |

| control 模式 | 支援的 action | 模式專屬參數與功能 |
| --- | --- | --- |
| 預設（省略 `mode`） | `identity`、`absence`、`census` | 指定內嵌 worker 的 `scriptSha256`，`encoded="-"`、`epoch=0`，timeout 上限 10 秒。依序查詢 boot/netns、iperf3 是否存在、原生程序與工作清冊。 |
| 預設 | `capability`、`start`、`status`、`release`、`collect`、`cancel` | 同樣指定 `scriptSha256`。傳入 base64 detached reservation（v1/v2、token、角色、身分），供工作能力檢查、啟動、查詢、同步放行、收集與取消。僅 release 使用正數 epoch。 |
| `batch` | `server`、`client`、`ready`、`client_ready`、`release`、`cancel`、`status` | `scriptSha256` 選擇 batch worker，另傳 `token`（32 位小寫十六進位）、base64 工作內容、非負 epoch，timeout 上限 52 秒。管理整批流量兩端的啟動與同步狀態。 |
| `continuous` | `start`、`status`、`read`、`stop`、`probe` | `encoded` 為 base64 的 `cityverse.continuous/v1` reservation，含 roundId、generation、intervalSeconds、身分及單一 job 綁定。read 的 epoch 為讀取游標，其他操作為 0。probe 另帶 `probe` 物件（port、count、intervalMs、responseTimeoutMs、lateGraceMs）與 `probeBinding`（64 位十六進位的本輪識別，必填），結果原樣帶回 `probeBinding`；非 probe 操作帶這兩欄即拒絕。不傳外層 token 或 scriptSha256，timeout 上限 10 秒。 |

## 檔案與功能

manager 啟動時對內嵌的 `legacy.sh` 與 `tuned.sh` 計算 SHA-256，分別對應 detached reservation v1 與 v2。控制請求、程序清冊及關機清理共用此對照。既有 caller 照常傳入 `scriptSha256`。

| 檔案（相對於本目錄） | 職責 |
| --- | --- |
| `main.go` | manager HTTP 與 PID 1 入口、請求驗證、worker 調度、連續流量生命週期、程序清冊及控制狀態追蹤。 |
| `closed_gc.go` | 檢查已關閉工作的保留條件並清理舊資料。 |
| `detached_schema_test.go` | 驗證 schema 對應到指定 worker 的摘要，涵蓋腳本文字變動、未知版本及不相容的 worker。 |
| `application_probe.go`、`application_echo_cohort.go` | 前者執行 UDP 探測、統計與 echo 服務，後者維護接收批次及 TCP 開關批次協定。 |
| `build.py`、`Dockerfile`、`go.mod`、`.gitignore`、`README.md` | 建置與 worker 匯出、映像組裝、Go 模組、產物排除及本模組說明。 |
| `patches/iperf3-3.21-accounting-clock.patch`、`patches/iperf3-3.21-single-udp-listener.patch` | 分別為 iperf3 加入計量起始時鐘與單向 UDP listener 最佳化。 |
| `application_probe_test.go`、`census_test.go` | 驗證 UDP 回應、cohort 收包與時間語意，以及程序清冊完整性。 |
| `continuous_test.go`、`continuous_independent_test.go` | 驗證連續工作的生命週期、游標、精確程序身分及不確定啟動狀態。 |
| `continuous_http_test.go`、`continuous_receiver_scope_test.go` | 提供離線 HTTP/程序測試環境與模擬 iperf，驗證批次切換後的 receiver stream 選取。 |
| `control_fence_test.go`、`readonly_fence_independent_test.go`、`process_revision_independent_test.go` | 驗證唯讀觀測、待執行控制及程序版本辨識。 |
| `scripts/{legacy,tuned,tuned-capability}.sh` | build.py 自 Python worker 匯出的 detached 腳本與能力檢查。 |
| `scripts/{batch,batch-free-ran,batch-shard,batch-shard-free-ran}.sh` | 建置時匯出的批次、分片與 free-ran 變體，供 Go embed。 |
| `cityverse-traffic-manager`、`iperf3`、`__pycache__/build.*.pyc` | 本機建置產物與 Python 快取。 |

One manager runs as PID 1 in each UE/N6 Pod's existing `traffic` container:

```text
Python transport → persistent HTTP connections → Go manager → fixed Bash workers → iperf3
```

Identity, detached status and global iperf3 absence read procfs/state directly,
without subprocesses. Both the 1–49 UE batch and larger detached paths use the
manager. Other
actions retain the existing worker scripts, durable reservation, deadlines,
common release epoch, sealed results and exact process/socket cleanup.
Each Pod uses downward-API identity. The local HTTP endpoint requires no
management credential; per-command ownership, bounds and token locks remain.
The endpoint is for the trusted local network.

## Build

From the repository root, with Go installed:

```sh
python backend/onprem/traffic_manager/build.py
docker build --network=none -t cityverse/traffic-manager:local backend/onprem/traffic_manager
```

The builder exports the exact Python worker strings into Go embed assets, then
builds a static Linux amd64 executable. No Go dependencies are downloaded. The
Dockerfile retains the original digest-pinned iperf3 base image.

### Single UDP listener build

The optional `udp-single-listener` Docker target patches ESnet iperf 3.21.
After accepting the final peer of a single, unidirectional UDP stream, upstream
binds a replacement listener that its server loop immediately closes. The patch
duplicates the existing connected descriptor for that close. It preserves the
stream socket, peer, cookie, buffers and accounting; multiple streams and
`--bidir` retain the upstream listener path. This reduces calls intercepted by
WSL mirrored networking without changing measurement duration or acceptance.

Build on Linux/WSL with gcc, make, autotools and static libc development files:

```sh
# Download the ESnet 3.21 tag archive separately. The builder checks its SHA256.
python backend/onprem/traffic_manager/build.py --iperf3-source /private/path/iperf-3.21.tar.gz
docker build --network=none --target udp-single-listener -t cityverse/traffic-manager:udp-single-listener backend/onprem/traffic_manager
```

Source: `https://codeload.github.com/esnet/iperf/tar.gz/refs/tags/3.21`.
The source SHA256 is pinned in the builder. Build receipts, including patch and
binary hashes, are in `.tmp/traffic-manager-build/iperf3-build.json`. Generated
binaries are local build artifacts. The default Docker target keeps stock iperf3.
This optimization alone does not establish live AI E2E acceptance.

Import the image into the target K8s container runtime. Use its **manifest
digest**, not the Docker configuration/image ID, for deployment.

### Package the reference image

The 20-UE install uses the `udp-single-listener` target for the UE manager
and scenario receiver. Both need the patched iperf3 accounting clock. On
Linux amd64, start in the repository root with the project's Python environment,
Go, gcc, make, autotools, static libc development files and Docker BuildKit.
Provide the ESnet 3.21 archive described above as `IPERF3_SOURCE`.

```bash
set -e
IMAGE_WORK=$(mktemp -d -p "$HOME" cityverse-manager.XXXXXXXX)
python backend/onprem/traffic_manager/build.py --iperf3-source "$IPERF3_SOURCE"
docker build --network=none --platform linux/amd64 --target udp-single-listener \
  -t cityverse/traffic-manager:reference backend/onprem/traffic_manager
docker run --rm --user 1000:1000 --read-only --entrypoint sh \
  cityverse/traffic-manager:reference -ec \
  'test -x /usr/local/bin/cityverse-traffic-manager && test "$(command -v iperf3)" = /usr/local/bin/iperf3 && iperf3 --version'
python backend/onprem/images/amf-upstream-image/export_oci.py \
  --image cityverse/traffic-manager:reference --output "$IMAGE_WORK/layout"
export CITYVERSE_TRAFFIC_MANAGER_ARCHIVE="$IMAGE_WORK/traffic-manager.oci.tar"
tar -C "$IMAGE_WORK/layout" -cf "$CITYVERSE_TRAFFIC_MANAGER_ARCHIVE" oci-layout index.json blobs
```

Pass the archive to the root README's `build-images.py values` command. It
reads the actual OCI manifest digest and prints the matching import commands.
Materialization binds the UE sidecar and application client/server profiles
to that same digest. A new installation can use a locally rebuilt archive
with a different digest.

For the current default artifact digests, OCI import commands and source rebuild
steps, see the [local native image guide](../../../infrastructure/onprem/README.md#local-native-images). Images use `IfNotPresent` and are not assumed to be published remotely.

## Enable

The formal city uses the manager image from the commissioned resident and
application profiles. Its native census and continuous workloads use that
binding directly. The separate WSL detached batch mode reads
`CITYVERSE_ONPREM_TRAFFIC_MANAGER_IMAGE` when scenario, batch and detached
traffic have been enabled together.

The retired receiver commissioning command has been removed. Building the manager produces a local artifact; existing N6 receivers require a separate deployment.

The backend reuses three connection lanes per exact Pod/container epoch: reads,
short writes and long batch workers. Long workers have separate admission slots.
Failed commands discard the connection and are not
automatically replayed or sent through exec as a fallback.

## Go verification

Export the worker scripts with the build recipe above, then run `go test ./...` in this directory on Linux. The in-module Go cases exercise the manager and application echo handlers.

## Optional application echo observations

The same manager binary supports `--application-echo :PORT` as an optional
application Pod sidecar. `controlled_receiver_template(application_probe=...,
probe_image=...)` renders its bounded resources, non-root security context,
native echo readiness check and TCP/UDP Service ports. `probe_image` must be an
explicit manifest digest built from the current source using the build steps
above; existing image digests do not acquire this capability automatically.
There is no additional management credential.

`application_probe` contains explicit `port`, `count` (2–1000), `intervalMs`
(5–200), `responseTimeoutMs` (10–1000) and `lateGraceMs` (0–1000). The caller
must select the demand for measurement and the listener must be commissioned.
The existing UE workload lease supplies the application address and the exact
UE source IP/TUN. Both UDP probes and TCP cohort readback bind to that source
and interface. No workload is restarted to obtain a measurement.

`udp-application-echo-roundtrip-v1` measures request/echo RTT and loss by each
request's response deadline. Late unique replies remain lost, and duplicate
replies never reduce loss. `udp-application-echo-forward-closed-cohort-v1`
compares the actual sent sequence cohort against unique packets observed by
the receiver until explicit close. Receiver timestamps have their own process
clock domain; no sender/receiver clock subtraction is performed. Both are
active application endpoint probe measurements, not iperf workload packet loss.

After the first selected measurement, the existing managed workload reader
continues sampling between decision rounds. Its per-lease memory buffer holds
at most 12000 sent sequences (`12000 // count` closed cohorts, capped at 128).
Each probe request carries the caller's current round binding (`probeBinding`),
which the result echoes and the caller verifies. Retained receipts keep the
validated summary plus a sequence-indexed timeline (sentAt, receiver receivedAt);
snapshots carry that timeline only for demands under active continuity, other
probe windows are stored as summaries with their evidenceRef. Receipts include actual windows,
sampler incarnation, attempt sequence and retention floor;
failed attempts remain visible. Grace, control/read time and unsent gaps between
cohorts are not manufactured into continuous offered traffic. Stopping the
existing workload lease stops this sampler. Buffer loss, a process restart,
insufficient resolution or an unconfigured listener cannot prove continuity.

Missing configuration is reported as `application-echo-not-configured`,
`application-route-not-configured` or `managed-probe-not-configured`; an actual
native transport/listener failure is `application-probe-unavailable`.
Loopback tests validate the producer protocol and adapters; production N6/TUN
reachability, image installation and QoS/continuity effects need live validation.

# iperf accounting time

The optional build pinned to ESnet 3.21 also applies `patches/iperf3-3.21-accounting-clock.patch`.
For a single, unidirectional UDP stream without omit time, JSON includes a `CLOCK_BOOTTIME` microsecond reading in `start.accounting_timestamp` around the native monotonic accounting start. The patch does not change sockets, timers, or counters.
The backend compares this start, local accounting duration, and collector boot clock within the same Linux boot to check a common interval and freshness. Wall-clock adjustments cannot change the validation result.
UTC is derived from the observation time for display only. Connection setup and process teardown are not treated as accounting start times.
Older binaries without this field use conservative estimation; malformed fields do not fall back to the old path and masquerade as valid. Build receipts also record the accounting patch SHA256.
