# 常駐 UE 註冊映像

以固定的 free-ran-ue commit `f5f7848585d69dabe2e2023de388833bb80e6581` 建置 gNB 與 UE 配對,加入 gNB 傳輸與服務切片補丁、常駐 UE 註冊、成員盤點、切片授權與服務小區識別。產出配對執行檔、測試結果、CLI 檢查與 OCI 封存。這是參考部署使用的配對,由根目錄 `make image-ue` 建置。

## 原生契約

| 項目 | 規則 |
|---|---|
| `ue-managed` | 一個常駐 UE,只完成 NAS 註冊,不建立 PDU、不建 TUN、不送流量。舊的 `ue` 指令是立即建立 PDU 的舊模式,不可當作僅註冊的退路 |
| 必填旗標 | `--config`、`--socket`、`--registration-timeout-ms`、`--control-timeout-ms`、`--stop-timeout-ms`,沒有預設逾時;`--validate-config` 只做離線驗證 |
| 授權服務 | UE YAML 需有 `ue.authorizedServices: [{dnn, sst, sd}, ...]`,SST 為 0–255,SD 為六位小寫十六進位;不支援無 SD、NR-DC、跳過 TUN、多個 PDU session |
| 註冊 NSSAI | 註冊請求帶全部授權服務的 S-NSSAI(1–8 個、去重排序),RegistrationAccept 必須剛好回傳同一組 Allowed NSSAI,缺漏、重複、格式錯誤或映射編碼一律失敗 |
| 切片授權狀態 | `cityverse.ue-nssai-authorization/v1`,狀態含 `requestedNssai`、`allowedNssai`、`sliceAuthorizationVerified`;只有目前註冊成功才會設為已驗證,重新註冊、拒絕、傳輸失敗或停止都會清除 |
| gNB 設定 | 必須明確設 `gnb.pduLifecycleMode: deferred` 與 `gnb.pduCompletionTimeoutMilliseconds`;已註冊的閒置 UE 沒有 PDU 期限,計時從註冊後第一則 NAS 開始 |
| 服務小區識別 | 每個 gNB 一個 NR cell,gNB ID 放在 36-bit NR Cell Identity 高位,本地 cell 號為 1;測試涵蓋 `000351`–`000354` |
| 每 session 上行終點 | gNB 依 TS 38.413 §8.2.1.2,把每個 PDU session 的 UL NG-U UP TNL Information(IPv4 位址與 TEID)存在該 UE,上行 GTP-U 以未綁定對端的 N3 socket 送往該位址;缺位址或非 IPv4 時退回設定檔 `upfN3Ip`。patch `fru-gnb-per-session-ul-tnl.patch`,映像 tag `registration-v1-nssai-ultnl`,能力 `cityverse.free-ran-gnb.per-session-ul-tnl/v1` |
| 控制介面 | 私有 Unix socket 上的 HTTP(目錄 0700、socket 0600,不重用既有 socket、不接受符號連結或他人擁有者),不是 TCP API |
| `/v1/activate` | 嚴格 JSON,欄位剛好是 `supi`、`incarnation`、`operationId`、`expectedRevision`、`dnn`、`sst`、`sd`、`timeoutMilliseconds`;重複、缺少、null 與未知欄位都失敗 |
| 重放與並行 | 隨機程序世代防重啟重放;相同操作重放回傳目前狀態而不重送 NAS,第一次之後的不同操作被拒;revision 為 compare-and-swap;逾時不視為不存在,也不會自動重新註冊 |
| 停止 | 明確的程序退役,含 NAS 取消註冊 ACK;沒有 ACK 為 `unknown`,不宣稱成功,也不證明 AMF/SMF/PFCP 已無紀錄 |

## 後端邊界

- `GET /api/gnb/ue-membership` 提供 `cityverse.ran-membership/v1` 成員快照(RAN 與 Xn 兩個 pool),格式同 AMF 的 `atomic-membership`。
- `domain/evidence/registration.py` 定義不可變的 profile、編譯文件解碼器與獨立的就緒契約,`runtime/ue/registration-profile.schema.json` 是它的外部格式。
- `runtime/ue/registration_driver.py` 的 `ResidentFreeRanKubeadmDriver` 與舊的 round-owned driver 明確分開,需要受信任的映像准入、版本化的身分對照、各 SUPI 允許清單與四項預算,沒有部署預設值。
- 常駐 Pod 不能被一般情境清理刪除、取代或取消註冊。
- 本機註冊狀態不等於就緒,仍需獨立的 AMF、RAN 與完整 SMF 普查;原生 `active` 也不等於 PDU 就緒。

## 離線建置

一般用 `make image-ue`。單獨執行時需要已有的原始碼、Go 1.25.5 linux/amd64 工具鏈與模組快取、已核可的基底 OCI 封存。建置固定 `GOPROXY=off`、`GOSUMDB=off`、`GOTOOLCHAIN=local`,缺少依賴會失敗而不會下載。

```bash
python3 backend/onprem/images/fru-registration-image-v1/build.py \
  --source-repo /path/to/free-ran-ue \
  --base-oci /path/to/base.oci.tar --base-sha256 <base archive sha256> \
  --go /path/to/go1.25.5/bin/go --module-cache /path/to/go/pkg/mod \
  --output /path/to/new-output
```

原始碼測試以受控的 NAS 對端走正式註冊函式,涵蓋 AKA、SecurityMode、RegistrationComplete、零個非預期 PDU 位元組、選定 DNN 與 S-NSSAI 的編碼、拒絕與未知、重複抑制,以及取消註冊的 ACK 與無 ACK。成功啟用後的完整 PDU、TUN 與流量需要實機驗證。

## 未涵蓋

- 多 session、使用中 session 的遷移或重建、實機 HA、應用吞吐量。
- 離線 OCI 封裝不等於容器執行期或實際協定測試。
