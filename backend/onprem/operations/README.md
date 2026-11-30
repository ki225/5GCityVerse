# 營運

佈建、用戶佈建、收集器與診斷。一般由 `./scripts/setup.sh` 與 `./scripts/destroy.sh` 呼叫,不需手動執行。

| 路徑 | 職責 |
|---|---|
| `deployment/commission_city.py` | 渲染工作負載計畫、設定本機儲存、建立主機網路並寫出原生環境 `environment.json` |
| `deployment/decommission_city.py` | 移除記錄的命名空間、volume 與網路連結 |
| `deployment/service_launcher.py` | 管理 API 與前端行程,見[啟動器](../../../docs/onprem-launchers.md) |
| `deployment/native_env.py`、`native_runtime.py` | 原生環境檢查與執行期準備 |
| `deployment/host_n6.py`、`policy_callback.py` | N6 主機路由與 PCF 回呼 |
| `provisioning/subscribers.py` | 透過 WebConsole 佈建 UE 用戶 |
| `provisioning/commissioned_subscribers.py` | 依佈建結果的身分對照決定用戶名冊 |
| `collectors/upf.py` | UPF 核心收集器,見 [UPF_COLLECTOR.md](collectors/UPF_COLLECTOR.md) |

## 用戶佈建

`setup.sh` 在 WebConsole 就緒後自動執行。依賴釘選的 free5GC v4.2.2 WebConsole(submodule `3878732bd6b16e6c9c26e87c2d107e58a9965f33`):[SubsData model](https://github.com/free5gc/webconsole/blob/3878732bd6b16e6c9c26e87c2d107e58a9965f33/backend/WebUI/model_subs_data.go)、[認證 web model](https://github.com/free5gc/webconsole/blob/3878732bd6b16e6c9c26e87c2d107e58a9965f33/backend/WebUI/model_web_auth_subs.go)、[HTTP handlers](https://github.com/free5gc/webconsole/blob/3878732bd6b16e6c9c26e87c2d107e58a9965f33/backend/WebUI/api_webui.go)、[路由](https://github.com/free5gc/webconsole/blob/3878732bd6b16e6c9c26e87c2d107e58a9965f33/backend/WebUI/routers.go)。

| 項目 | 規則 |
|---|---|
| 認證欄位 | Go 欄位名是 `WebAuthenticationSubscription`,但 JSON 標籤是 `AuthenticationSubscription`,佈建器送後者 |
| 建立 | 明確呼叫 `POST /api/subscriber/{supi}/20893/1`,帶 `/1` 固定預期數量 |
| `gpsis` | 每個 payload 帶唯一的單元素 `gpsis`,因為 handler 會讀 `Gpsis[0]`,省略可能在寫入前失敗 |
| 存在判斷 | 不存在的用戶的個別 GET 可能回 200 與零值 `SubsData`,所以不用 404 判斷;改先讀 `/api/subscriber`、檢查身分唯一、建立缺少的、逐一讀回,並確認名冊內每個身分剛好存在一次 |
| 名冊 | 來自佈建的身分對照(`--identity-mapping`):只佈建其中的 SUPI,每個對應池索引 `SUPI - 208930100000001`(0..999)與憑證群組 `index // 250`;超出此池的 SUPI 會被拒絕 |
| 比對 | 只比對受管欄位,忽略未要求的回應預設值(如加密中繼資料、空的 flow 陣列);欄位格式錯誤或重複項目會失敗 |

選項:`--credentials-file`(UE 憑證群組)、`--identity-mapping`、`--subscriber-index`(只佈建單一池索引)、`--commissioned-environment`、`--apply`(不加則不寫入)。

```bash
python -m backend.onprem.operations.provisioning.subscribers \
  --commissioned-environment "$STATE/environment.json" --apply
```

## 認證與密鑰

| 變數 | 說明 |
|---|---|
| `CITYVERSE_ONPREM_WEBCONSOLE_URL` | WebConsole 位址 |
| `CITYVERSE_ONPREM_WEBCONSOLE_TOKEN` | 以 Secret 提供的 token |
| `CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE` | 含 `username`、`password` 的 JSON(`make` 備妥的帳密檔) |
| `CITYVERSE_ONPREM_WEBCONSOLE_USERNAME`、`..._PASSWORD` | 由環境注入 |

沒有 token 時送 `POST /api/login`,回傳的 `access_token` 只留在記憶體。憑證不會出現在 CLI 參數、報告或例外訊息,傳輸不會停用 TLS 驗證。

## 既有用戶的安全限制

- 個別 GET 讀到的是 `webAuthenticationSubscription`,它的序號是 **web 副本**,不是 UDR/UDM 使用的即時認證狀態。釘選版本的 PUT/PATCH 會把此副本轉回執行期認證資料,重放序號可能抹掉 AKA 進度。
- 因此未變動的用戶一律不寫入,偵測到差異時停止佈建,不發出不安全的 PUT/PATCH。自動且安全的差異修復尚未完成,需要保留即時認證欄位的原子資料庫更新。
- 摘要回報 `webCredentialsMatched: true` 與 `runtimeCredentialsVerified: false`,不是 `credentialsMatched: true`。只有獨立的執行期 Mongo 讀取器能確立後者,WebConsole 讀回成功不證明即時 AKA 憑證正確。
- 彙總的 `GET /api/subscriber` 逾時 30 秒(實測 1000 筆需 9.031 秒,曾超過舊的 10 秒上限),其他請求 10 秒。寫入不會自動重試,傳輸失敗後請先檢查並保留既有紀錄再繼續;彙總逾時不會被回報為佈建成功。
