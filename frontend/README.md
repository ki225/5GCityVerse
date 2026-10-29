# 5GCityVerse frontend

產品固定採用 onprem，所有啟動方式都提供 production build。`dev`、`preview` 是同一套正式啟動流程的別名，沒有獨立的開發 API 或 cloud UI。

介面固定為繁體中文，直接進入存取授權或城市畫面

開啟頁面即顯示城市地圖，可直接點選建築設定需求。後端網路未就緒時，地圖上方顯示一行可展開的狀態；展開後可查看原因及網路初始化詳情。此時接入預覽與實驗啟動保持停用，不會啟動 UE；草稿只保留於本次頁面。這是同一產品的需求編輯狀態，不會切換執行環境或偽造網路就緒。

## 建置與啟動

Node.js >= 22.12，於 `frontend/` 執行：

```bash
npm ci
npm run build
npm start
```

預設瀏覽器入口為 `http://127.0.0.1:5173`。Node server 提供 `dist/`，將 `/api`、網路觀測及 `/ws` 代理到 onprem 後端 `http://127.0.0.1:8000`。伺服器環境變數 `CITYVERSE_BACKEND_URL` 可改後端 origin；`PORT`、`FRONTEND_HOST` 可設定監聽位置。對外 TLS 由部署的反向代理提供。

預設採同源 API 與 WebSocket。需要不同 origin 時，可在建置前使用 `.env.example` 的 `VITE_API_URL`、`VITE_WS_URL`。任何 `VITE_` 值都會進入瀏覽器，不得放入秘密。
