# 啟動器

`./scripts/setup.sh` 與 `./scripts/destroy.sh` 內部會呼叫啟動器來啟停 API 與前端。部署與移除見[根目錄 README](../README.md)。本文件說明啟動器本身,用於只重啟應用的情況。

## 重啟應用

基礎設施保持不動,只重啟 API 與前端。`STATE` 為 `setup.sh` 印出的狀態目錄。

1. **載入環境**:使用部署時產生的 `operator.env`。

```bash
source "$STATE/operator.env"
```

2. **檢查**:確認工具、設定與連接埠。

```bash
./scripts/setup.sh --check --env-file .env --native-environment "$STATE/environment.json" --deep
```

3. **啟動**:前端執行 `npm run build` 後 `npm run start`。

```bash
./scripts/setup.sh --start --native-environment "$STATE/environment.json" --state-file "$STATE/runtime.json"
```

4. **停止**:只停應用,不移除基礎設施。停止前請先結束情境。

```bash
./scripts/stop.sh --state-file "$STATE/runtime.json"
```

## 選項

| 選項 | 預設 | 說明 |
|---|---|---|
| `--state-file` | `.tmp/onprem/runtime.json` | 行程狀態檔,停止時需傳同一個 |
| `--env-file` | `.env` | dotenv 檔 |
| `--backend-host`、`--backend-port` | `127.0.0.1`、`8000` | 後端位址 |
| `--frontend-host`、`--frontend-port` | `127.0.0.1`、`5173` | 前端位址 |
| `--native-environment` | 無 | `commission_city` 產生的 `environment.json` |
| `--readiness-timeout` | 120 秒 | 每個服務的就緒等待 |
| `--shutdown-timeout` | 420 秒 | 停止時後端完成收尾的上限 |
| `--use-existing-backend` | 關 | 只啟動前端,沿用已在執行的後端 |
| `--preflight-only` | 關 | 只檢查不啟動 |
| `--backend-command`、`--frontend-command` | 內建 | 自訂指令,也可用 `ONPREM_BACKEND_COMMAND`、`ONPREM_FRONTEND_COMMAND`;自訂指令不代表城市已佈建 |

## 行為

| 項目 | 說明 |
|---|---|
| 後端指令 | `python -m backend.onprem.api.system.server` |
| 前端 | 監聽位址與 API 代理使用 `PORT`、`FRONTEND_HOST`、`CITYVERSE_BACKEND_URL` |
| 就緒檢查 | 原生後端 `/api/system/live`,其餘後端 `/api/system/health`,前端 `/` |
| 外部後端 | 先檢查 `/api/system/live`,回 404 或 405 時改查 `/api/system/health`;其生命週期不受啟動器管理 |
| `.env` | 單行字面值,不執行 shell、不展開變數,既有環境變數優先;託管後端必須有 `OPENAI_API_KEY`,模型預設 `gpt-5.5` |
| 前端環境 | 只收到公開白名單,狀態檔只存行程身分與網址,不存指令或 dotenv 值 |
| 行程管理 | 獨立 Linux process group,以 boot ID、PID、啟動時間核對身分,序列化操作 |
| 啟動失敗 | 清理已啟動的 process group |
| 停止 | 先 TERM,逾時再 KILL,不掃描連接埠;指令不可自行 daemonize |
| 日誌 | `.tmp/onprem/logs/`(`setup.sh` 部署時在 `$STATE/logs/`) |
| 需求 | Linux Python 3.11+、Linux Node.js 22.12+,拒絕 `/mnt/` 下的 Windows Node/npm;先啟用後端 venv 或設 `ONPREM_PYTHON` |
