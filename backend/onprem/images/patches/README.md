# NF 映像補丁

## 建置入口

| 映像 | 上游來源 | 補丁順序 | 對應的上游變更 |
|---|---|---|---|
| AMF | `free5gc/amf@d2020abc0a0853907ffe635ae4d1749400f07b0f`,由 [prepare.py](../amf-upstream-image/prepare.py) 匯出 | `amf-stale-context-map`、`amf-membership-v1`、`amf-oam-empty-array` | [AMF PR #323](https://github.com/free5gc/amf/pull/323)(OAM 空陣列) |
| SMF | `free5gc/smf@2232d2992f204207e58830ac8ee55bf0cd832f92`,封存並釘選於 [Dockerfile](../smf-image/Dockerfile) | [onprem-deployed-baseline](../smf-image/patches/onprem-deployed-baseline.patch)、[session-qer-actuator](../smf-image/patches/session-qer-actuator.patch)、[no-operation-token](../smf-image/patches/no-operation-token.patch)、[session-ambr-authorization](../smf-image/patches/session-ambr-authorization.patch)、[path-cache-concurrency](../smf-image/patches/path-cache-concurrency.patch)、[managed-qos](../smf-image/patches/managed-qos.patch)、[direct-session-selection](../smf-image/patches/direct-session-selection.patch) | [SMF PR #290](https://github.com/free5gc/smf/pull/290)(路徑快取同步) |

建置見 [AMF 配方](../amf-upstream-image/README.md) 與根目錄的 `make image-smf`、`make image-amf`。

## 修改補丁

1. 匯出固定 commit 的乾淨來源。
2. 依序套用表中位於該補丁之前的補丁。
3. 針對這個中間樹重新產生該補丁。
4. 執行同一個映像配方,確認補丁可套用且回歸測試通過。

切換上游釘選時,先確認新 commit 已含哪些修正,再把剩餘補丁 rebase,最後才選用重建後的映像 digest。

## 其他補丁

| 補丁 | 作用 |
|---|---|
| `udm-udr-auth-get-retry.patch` | UDM 讀取 UDR authentication subscription 時,對連線建立失敗做有限重試 |
| `pcf-oam-cors-handler.patch` | 移除逐請求的 CORS middleware 註冊 |
| `fru-*.patch` | free-ran-ue 的 gNB 與 UE 補丁,由 [gNB](../fru-gnb-image/README.md) 與[註冊](../fru-registration-image-v1/README.md)配方依序套用 |

原本的 `_test.go` 與歷史測試啟動器已移除,配方只執行對已修補原始碼的建置期 `go test`。
