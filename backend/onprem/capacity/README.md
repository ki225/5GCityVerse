# Capacity

容量設定與既有證據判讀，不自行產生流量。

| 檔案 | 職責 |
| --- | --- |
| `admission.py` | 校準用途的 candidate 設定與 admission。 |
| `performance.py` | 解析 per-flow／shard 的容量量測與效能條件。 |
| `verdict.py` | 供 API／舊 planner 使用的容量 verdict。 |
| `receipts.py` | 檢查 manifest 與原生結果／清理收據的一致性。 |
| `promotion.py` | 驗證既有容量 grant；startup 的選用路徑仍會使用。 |

這次搬移不新增容量測試或五輪門檻。公開需求仍為單一／混合 slice，總和 1–100；明示 AI trial 與 verified capacity 的既有區分保留。
