# 操作流程

部署完成後(見[根目錄 README](../README.md))在前端走完一個情境。前端 `http://127.0.0.1:5173`,後端 `http://127.0.0.1:8000`。

## 確認網路

1. **看地圖**:應有 4 個 gNB 與 1 個 Central、2 個 Distributed、4 個 Edge 站點,資料來自 `GET /api/scenarios/service-profiles`。
2. **看註冊結果**:20 位居民皆註冊成功,各自的服務 gNB 在啟動進度與情境視圖可查;失敗的 UE 在 `GET /api/city/bootstrap-status` 的 `perUe` 有原因。
3. **確認就緒**:`bootstrap-status` 的 `state` 為 `ready`、`registeredUes` 為 20。

## 執行情境

1. **建立需求**:在城市工作區加入一位居民,選 eMBB、UDP 上行 1,200,000 bps、品質「基本」(接收端目標 1,000,000 bps)、連線保持「只觀察」。
2. **保存並鎖定**:按「保存」再按「鎖定需求」,伺服器固定版本、UE 對應與執行輸入。對應 `POST /api/scenarios/create-draft`、`/freeze`。
3. **啟動**:按「啟動情境」(`POST /api/scenarios/start`)。每個需求各自完成配置 gNB 與 UPF、PDU session、應用 Pod 與流量工作,直到 `traffic-active`。
4. **看量測**:工作區顯示每台 UE 的連線進度、接收端速率與封包數(`GET /api/scenarios/readiness`、`connection-progress`)。要證明指定位置有流量,需把該 UE、實際連線與同一輪接收端的正向封包或 bytes 對起來,Pod Ready 或接收視窗為零都不夠。

## AI 決策

1. **自動決策**:執行中的情境會自動討論、選擇動作、執行並比較後續接收區間。
2. **手動觸發**:按「執行本輪 AI 決策」(`POST /api/ai/retry-decision`,帶 `roundId` 與 `Idempotency-Key`)。
3. **核對**:查看動作讀回與調整前後的接收端量測(`GET /api/scenarios/action-evidence`、`action-logs`);寫入成功要有對應的後測才能說明調整有幫助。
4. **模型不可用**:回報 `model_unavailable`,沒有模型用量也沒有原生操作。

可用的動作由已配置的提供者與執行中的部署決定,清單見 `backend/onprem/runtime/scenarios/decision_actions.py`。

## 切換與結束

1. **下一個情境**:按「建立下一情境需求」,選第二位居民並重複保存、鎖定與啟動;核對前一輪已釋放,新一輪的量測屬於新的 ID。
2. **結束**:按「停止」(`POST /api/scenarios/end`,帶同一輪 `roundId` 與 `Idempotency-Key`),確認流量與應用已釋放。相容的註冊與 PDU session 可能保留。
3. **重啟後**:重新開啟該輪即可接續紀錄的進度。

只重啟應用見[啟動器](onprem-launchers.md),移除整個部署用 `./scripts/destroy.sh --yes`。
