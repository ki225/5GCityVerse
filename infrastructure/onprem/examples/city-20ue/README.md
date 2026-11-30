# 20 UE、4 gNB 參考城市

`count=20` 的城市,含名冊、佈建範本與原生後端需要的營運範本。部署由根目錄的 `./scripts/setup.sh` 呼叫,不需手動使用本目錄。

| 路徑 | 內容 | 來源 |
|---|---|---|
| `city.json`、`profiles.json`、`runtime.json`、`ue-positions.json` | 城市、設定檔、執行期設定與 UE 位置,供編譯器使用 | `generate.py` 產生 |
| `commission/` | 身分對照、註冊 profile、佈建範本、用戶憑證群組 | `generate.py` 產生 |
| `operator/` | AI 提供者與情境資源的範本,見 [deployment-sources](operator/deployment-sources/README.md) | 手動維護 |

## 產生器

| 指令 | 說明 |
|---|---|
| `generate.py write [--ues 20] [--gnbs 4]` | 重新寫出本目錄的檔案 |
| `generate.py check` | 檢查已提交的檔案是否與產生器一致 |
| `generate.py materialize --context <ctx> --values <values.yaml> --output <dir>` | 寫出絕對路徑的城市輸入清單(`city-inputs.json`)與佈建範本(`commission-template.json`),供渲染與佈建使用 |

## 限制

| 項目 | 說明 |
|---|---|
| 憑證 | 使用 free5GC 公開測試值(PLMN 208/93),不是密鑰 |
| SUPI 範圍 | 從 `208930100000001` 起(`core/settings.py` 的 `BASE_IMSI`),`(supi - base) // 250` 為憑證群組,低於基底的 SUPI 會被佈建拒絕,所以 WebConsole 預設的 `208930000000001` 起範圍不可用 |
| 性質 | 範例輸入,不是核准的實際名冊 |
