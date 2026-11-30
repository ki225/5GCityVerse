# 映像

自行建置或修補的 NF、RAN、UE 映像配方。參考部署由根目錄的 `make` 建置前四項,不需手動執行各配方。所有配方都不會推送、匯入或部署映像,輸出目錄必須事先不存在。

## 映像總表

| 目錄 | 映像 | 用途 | `make` 建置 |
|---|---|---|---|
| [amf-upstream-image](amf-upstream-image/README.md) | `cityverse/amf` | 含 UE 成員快照與 OAM 修正的 AMF | 是 |
| `smf-image` | `cityverse/smf:managed-session-qos` | 含 managed QoS 與直接 session 選擇的 SMF | 是 |
| [fru-registration-image-v1](fru-registration-image-v1/README.md) | `cityverse/free-ran-ue` | 常駐 UE 與 gNB 配對(僅註冊、服務切片授權、服務小區識別) | 是 |
| [../traffic_manager](../traffic_manager/README.md) | `cityverse/traffic-manager` | 流量管理器與 iperf3 3.21 | 是 |
| [fru-gnb-image](fru-gnb-image/README.md) | `cityverse/free-ran-ue` | 多切片 NG Setup 的 gNB | 否 |
| [fru-traffic-image](fru-traffic-image/README.md) | `cityverse/free-ran-ue` | 附加 iperf3 的 UE | 否 |
| [callback-image](callback-image/README.md) | `cityverse/af-callback-deps` | PCF 回呼的依賴映像 | 否 |
| [pcf-oam-image](pcf-oam-image/README.md) | `cityverse/pcf` | 含 OAM 修正的 PCF 候選映像 | 否 |
| [pcf-boot-receipt-image](pcf-boot-receipt-image/README.md) | PCF | PCF 啟動憑據的重播配方 | 否 |
| [ueransim-device-image](ueransim-device-image/README.md) | `cityverse/ueransim-device` | UERANSIM 裝置映像 | 否 |

`smf-image/upstream/` 的 SMF 原始碼封存(`smf-<commit>.tar`)不納入版控,建置前需自行放入,Dockerfile 會以內建的 SHA-256 驗證。

另有 `patches/`(各 NF 的補丁,見[說明](patches/README.md))與 `oci_overlay.py`(在 OCI 基底上疊加執行檔的共用邏輯)。映像的角色與釘選資訊見 [images.yaml](../../../infrastructure/onprem/images.yaml)。

## 對外介面

| 元件 | 介面 | 作用 |
|---|---|---|
| AMF | `GET /namf-oam/v1/ue-membership` | UE 成員快照,含尚未發布 SUPI 與未註冊的 context、程序世代與修訂 |
| gNB | `GET /api/gnb/ue-membership` | gNB 成員快照,含程序世代與修訂 |
| 常駐 UE | `GET /v1/status`、`POST /v1/activate`(管理 socket) | 查詢狀態;以 `dnn`、`sst`、`sd` 啟用已授權服務 |
| SMF | `GET /nsmf-oam/v1/sm-contexts` | SM context 原子成員快照 |
| SMF | `GET /nsmf-oam/v1/session-active-inventory`、`upf-control-capability`、`session-qer-capability` | 活動 session、UPF 控制能力、QER 能力 |
| SMF | `POST /nsmf-oam/v1/upf-control/{read,register,selection,unregister}` | 讀取、登錄、切換接納、移除 UPF |
| SMF | `POST /nsmf-oam/v1/session-qer-inventory`、`session-qer-actuation`、`qer-actuation` | 讀取與依版本變更 session 的 QER 速率 |
| SMF | `POST /nsmf-oam/v1/session-selection` | 指定下次 PDU 使用的 UPF,省略 `target` 則讀取實際 UPF |
| callback | `GET /health`(TCP 9082) | 容器健康檢查,PCF 的 HTTP/2 回呼也由同一埠接收 |
| PCF | `/oam` 路由群組 | 沿用既有 OAM handler |

啟用 managed QoS 時(`CITYVERSE_MANAGED_QOS_SOCKET`、`CITYVERSE_MANAGED_QOS_LOCK`),SMF 的兩個 HTTP QER 寫入 handler 回傳 `403`。
