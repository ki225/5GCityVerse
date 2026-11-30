# 城市地圖模組

## 目錄

```text
city-map/
├── CityNetworkMap.tsx   # 地圖入口與互動整合
├── components/          # Canvas、基礎設施卡片、節點詳情
│   ├── demand/          # 需求編輯、工作區、AI 決策證據
│   └── scenario/        # 啟動進度、UE 連線進度、AI 討論、事件紀錄
├── context/             # 需求草稿、監看、正式 intent 與人口
├── domain/              # 地圖物件、地標、需求模型、啟動顯示
├── rendering/           # 繪圖、投影、幾何與需求標記
│   └── painters/        # 建築、人、地標、網路設備
├── data/                # 城市預設與場景
├── services/            # 基礎設施、觀測、服務轉接
└── styles/              # 地圖、版面與需求卡片樣式
```

測試放在被測程式旁,外部使用者直接匯入實際的入口、元件或 context 路徑,沒有舊路徑的轉接層。`domain` 定義物件與需求資料,`rendering` 負責繪製,`data/presets.ts` 組出城市設定。

## 基礎設施卡片

選取 DataCenter 或 gNB 會在地圖右側的共用詳情區開啟 `InfraCard`,建築也使用同一區。開啟時 Canvas 以 CSS transform 平滑左移,關閉時還原,不會重建繪圖器。NF 會對應到所屬的 DataCenter。

| 項目 | 說明 |
|---|---|
| 關閉方式 | 關閉鈕、Escape、點空白處,或擁有它的外掛卸載 |
| 即時 Pod | `GET /api/city/infra`(唯讀),顯示觀測時間、Pod 階段與就緒、Node、IP、容器 requests 與 limits、重啟次數、映像;沒有 CPU 與記憶體實際用量,不可把 requests 當作用量 |
| 站點判定 | 後端優先採用 Pod 的站點標籤,沒有有效標籤時依工作負載的設定站點比對,並在卡片標示 |
| 失敗讀取 | 不顯示成「零個 Pod」,設定值也不會冒充即時值 |
| 隱私 | Pod API 不回傳環境變數、Secret 或 volume 定義 |

## 資料來源與讀取

- 只有主要入口會掛載地圖,使用 `frontend/server.mjs` 的同源代理,沒有獨立的實驗入口或第二份 Vite 設定。
- 只在選取或手動重新整理時讀取,切換或關閉會取消進行中的請求,逾時 12 秒。
- 讀取不會產生連續的繪圖迴圈,移動地圖物件也不會遷移 Pod。
- 其他來源可設定 `VITE_CITY_INFRA_API_URL` 或注入 `InfraSource`。

## 測試

在 `frontend/` 執行,方式見[前端說明](../../README.md)。
