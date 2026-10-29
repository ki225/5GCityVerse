# 城市地圖模組

## 目錄與職責

```text
city-map/
├── CityNetworkMap.tsx       # 產品地圖入口與互動整合
├── components/             # Canvas、建築需求卡、需求流程、infra 卡片
├── context/                # 城市需求草稿與正式 intent 狀態
├── domain/                 # 地圖物件、地標、需求編譯及其測試
├── rendering/              # Renderer、投影、幾何、解析度與需求標記
│   └── painters/           # 建築、人物、地標及網路設備繪製器
├── data/                   # 城市預設配置、匯出的 infra 配置
├── services/               # Infra 讀取與回應驗證及其測試
└── styles/                 # 地圖、產品版面與需求卡樣式
```

測試與被測程式放在同一目錄。外部使用者直接匯入入口、元件或 context 的實際路徑；沒有舊路徑轉接檔。

`domain` 定義物件與需求資料，`rendering` 負責繪圖；`data/presets.ts` 組合城市配置。`context/CityDemandContext.tsx` 管理需求草稿，`context/FormalIntentContext.tsx` 管理正式提交與重試。資料夾搬移不改變座標、元件外觀、事件驅動繪圖或 API 契約。

## Infra 資訊卡

點擊地圖上的 DataCenter／gNB，會在地圖區右側共用詳情區開啟 `InfraCard`，建築也使用同一區域。開卡時 Canvas 使用 CSS transform 平滑向左位移，關卡回復；元件切換不重建 renderer。NF 會解析到其所屬機房。卡片在地圖範圍內獨立捲動，不會增加頁面高度。
關閉按鈕、Escape、選取空白處或卸載所屬插件會關閉卡片。Central 保留城外座標；設備清單與臨時事件入口目前暫時隱藏，畫布不再繪製固定 Central 插圖與其連線。

卡片分為兩個資料來源：

- **即時 Pod**：只讀 `GET /api/onprem/city-infra`，顯示觀測時間、Pod phase／Ready、Node、IP、容器 requests／limits、重啟次數與映像。CPU／記憶體使用量尚未提供，不能將 requests 當作實際使用量。
- **配置定義**：由 `infrastructure/onprem/values.yaml` 匯出，與目前執行狀態分開顯示。Edge 目前為預留站點，沒有配置的 NF Pod。

後端優先採用 Pod 的站點標記；缺少有效標記時按 workload 的配置歸屬對照，卡片會標明。
讀取失敗不顯示為「零 Pod」，也不把配置值當作即時值。Pod API 不傳回 env、Secret 或 volume 定義。

## 執行與資料來源

地圖只由產品主入口掛載，使用 frontend/server.mjs 的正式同源 API 代理。沒有 standalone lab 入口或另一組 Vite 配置。
其他來源可用 VITE_CITY_INFRA_API_URL 指定 endpoint，或注入 InfraSource。
選取／手動更新時才發送讀取，切換與關閉會取消 pending request；12 秒逾時。
讀取不建立持續 Canvas 繪圖迴圈，移動地圖物件不會遷移 Pod。

更新配置資料：

    python -m backend.onprem.application.city_infra --export-config frontend/src/city-map/data/infra-config.json

驗證使用 frontend/ 的 npm test 與 npm run test:e2e。詳見 [產品啟動與正式需求流程](../../README.md)。
