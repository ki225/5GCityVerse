# 佈建設定範本

佈建會把渲染結果、啟動工作負載清單、居民憑證參照、接收端 Pod 與 Service 範本、SMF 路由設定寫入安裝的 state 目錄。本目錄的 JSON 範例只示範格式,實際的 SMF 位址、節點與檔案路徑由 `setup.sh` 填入。

| 檔案 | 內容 |
|---|---|
| `deployment-sources.example.json` | 入口:指向部署計畫、觀測來源與啟動訂閱,含啟動階段與基礎設施逾時 |
| `deployment-plan.example.json` | 部署計畫:要建立的、保留的與渲染的 manifest |
| `observation-sources.example.json` | 觀測來源:session 與應用 |
| `sessions.example.json` | SMF 位址、請求逾時、網路範圍與目標 |
| `applications.example.json` | 應用範本、slot、profile 綁定與 manager 映像 |
| `bootstrap-subscriptions.example.json` | 啟動時佈建用戶使用的憑證檔 |
