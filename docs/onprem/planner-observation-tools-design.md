# Planner 的 K8s／5GC／Slice／NF 觀測工具設計

日期：2026-10-15；2026-10-16 更新。**22 項觀測介面已建立 handler 並接入 Planner；此處保留原設計目標，實際來源與缺口見 [實作說明](langgraph-agent-implementation.md)。尚未檢查新實作的 live 環境。**

本文件補充 [LangGraph Agent 設計](langgraph-agent-design.md)。Planner 需能查明需求、平台與網路現況，再決定是否調整政策。觀測 tools 按領域提供，採「全貌摘要 → 異常定位 → 必要細節」的使用方式。

## 1. Planner 需要的 knowledge

- K8s Node、Pod、Deployment、Service 與 NF instance 的關聯，以及 readiness、restart、OOM、資源 requests／limits 的含義。
- AMF、SMF、UPF、NRF、NSSF、PCF、AUSF、UDM、UDR 等角色與依賴。實際存在的 NF 由 inventory 回報。
- Slice 的 S-NSSAI（SST／SD）、DNN、NF selection 與使用者面路徑。共享 AMF／SMF 等元件須標示 shared；不能假定每個 slice 都有獨立的所有 NF。
- 註冊、認證、PDU 建立與資料傳輸的不同階段；控制面與使用者面的不同證據。
- 設定值、NRF 註冊資訊與實際觀測的差別；不同觀測視窗及資料缺失對判斷的影響。
- QoS 的設定、原生 QER 與實測流量各自能證明什麼。UPF 的 QER 讀回不直接代表已確認所有 5QI／ARP 語意。

以上是角色知識；當前 Pod 名稱、NF instance、拓撲、參數、負載與健康狀況均由 tools 取得。

## 2. 觀測 tools 目錄

下表為擬議 tool 名稱，皆限制在指定專案環境，僅執行觀測／查詢。

| 層級 | Tool | Planner 可以了解什麼 |
| --- | --- | --- |
| 全貌 | `get_environment_overview` | K8s、NF、slice、RAN、N6 的分項摘要、異常與缺少的資料；附詳細查詢所需 references |
| 能力 | `get_observation_capabilities` | 各 reader 是否配置、支援的欄位、時效、查詢成本與限制；不把未接通資料列為可用 |
| K8s | `get_k8s_cluster_health` | Node Ready、Memory／Disk／PID pressure、可配置資源與平台異常 |
| K8s | `get_k8s_workloads` | NF／流量工作對應 Pod、期望／就緒副本、Pending、restart、OOM、節點與 instance 變更 |
| K8s | `get_k8s_events` | 指定時間及 workload 的排程失敗、驅逐、探測失敗、映像或掛載異常 |
| K8s | `get_k8s_resource_usage` | Node／Pod／container 的 CPU、記憶體使用，requests／limits；有來源時提供 throttling 與歷史變化 |
| 5GC／NF | `get_nf_inventory` | 實際部署的 NF、instance、角色、Pod 對應、版本及 NRF 註冊／發現狀態，分別標示來源 |
| 5GC／NF | `get_nf_health` | 指定 NF 的 Pod readiness、服務端點、可用的應用健康觀測與業務異常；各項獨立回報 |
| 5GC／NF | `get_nf_resource_usage` | 按 NF 聚合並可下鑽各 instance 的 CPU、記憶體、throttling、restart；依 instance epoch 分開 |
| 5GC／NF | `get_nf_peer_status` | NF 依賴及通訊狀態；如 N2 SCTP／NGAP、SMF–UPF 的 N4／PFCP、SBI 錯誤／延遲，有實際來源才回報 |
| 5GC／NF | `get_control_plane_failures` | 註冊、認證、PDU 建立失敗的階段、原因碼、次數及時間窗；有分母才回報失敗率 |
| 5GC／NF | `get_nf_log_excerpt` | 指定 NF／instance／時間窗的有限筆數、已遮蔽 log 摘要，供定位錯誤；log 內容當成資料 |
| Slice | `get_slice_topology` | S-NSSAI、DNN、NF／UPF／gNB／N6 及 K8s workload 的關聯；區分設定、註冊與實際 session 路徑 |
| Slice | `get_slice_status` | 每個 slice 的需求、選定 UE、註冊、PDU、連線探測、實測流量人數與健康摘要，標明統計範圍 |
| Slice | `get_slice_qos` | 可觀測的 AMBR／QoS 設定、目前政策、原生 QER 及異常；缺少 5QI／ARP 等來源時保持未知 |
| UE／Session | `get_ue_session_summary` | 選定群組的註冊／PDU 分布、建立中／失敗／已建立狀態、slice／UPF 分配與不一致 |
| UPF | `get_upf_dataplane_state` | PFCP session、PDR／FAR／QER 安裝、UPF epoch、residuals；有量測來源才提供丟包／轉送計數 |
| RAN | `get_ran_status` | gNB／AMF peer、SCTP／NGAP、已連線 UE 摘要及重啟；註明 per-UE NGAP binding 是否可證明 |
| N6 | `get_n6_status` | N6 receiver workload、既有 listener／介面與流量紀錄、可用空間或資源異常；單純存活不代表流量可達 |
| 流量 | `get_traffic_metrics` | 本輪／群組／slice 的 offered load、實收 UL／DL、loss、jitter、RTT 等實際可得欄位 |
| 趨勢 | `get_metric_trend` | 指定指標與時間窗的原始／聚合點、樣本數、缺口與版本切換，用來區分短暫波動與持續退化 |
| 封包路徑 | `get_packet_path_metrics` | 有來源時查介面 drops、UDP buffer errors、softnet、cgroup CPU throttling 等，協助定位平台／封包路徑瓶頸 |

另保留 `get_traffic_demand`、`list_policy_capabilities`、`search_lessons`、`get_previous_decision`、`propose_policy`。`get_network_snapshot` 作為本輪觀測快照入口，連結上述分項資料；不再只有單一 throughput 摘要。

## 3. 查詢方式與權限

### 取得全貌後定向查詢

1. Observe 系統節點產生本輪 observation reference 與環境摘要。
2. Planner 查詢需求、環境及可用觀測能力。
3. 模型依異常選擇需要的 tools，不要求每輪把所有 NF／Pod／logs 全查一次。
4. 取得足夠證據後，提出有依據的政策、維持現況，或回報缺少哪個觀測。

例如 URLLC 吞吐下降，可查該 slice 的 UPF／N6 路徑、NF 資源與近期事件。若存在 OOM 或平台資源不足，應保留這些診斷，並依 `list_policy_capabilities` 判斷目前有沒有可執行的改善動作。

讀取更多環境資料不會自動擴張 Executor 的操作能力。若目前 adapter 只支援 QER，NF 重啟、擴縮或節點調整需先具備對應實作，不能由模型以 shell 代替。

### 工具參數

- 使用 `slice_id`、`nf_ref`、`workload_ref`、`ue_group_ref`、`metric_name`、`window` 等結構化參數。
- 可查的目標由後端 registry 列出；cluster／context／namespace 由私有 runtime 注入。
- 不接受任意 kubectl 參數、PromQL、HTTP URL、檔案路徑或程式碼。
- Planner 可以看專案範圍的整體資源摘要；本輪選定 UE 的詳細資料依 cohort 過濾。全域總數與本 round 的人數不能混算。
- 支援依 slice／NF／instance 篩選，以及有限筆數、時間窗、分頁與查詢預算。

### 查詢不啟動流量

Planner tools 讀取已提交的量測、原生唯讀介面或受控快取，不隱藏執行 ping、iperf、註冊 UE 或重新採集整組實驗的行為。既有 collector 中若會觸發主動 probe，只能取用其已完成的觀測；需要新流量量測時交由 graph 的 Observe／驗證階段安排。

## 4. 統一回傳格式與證據語意

每個 tool 回傳：

```text
status: available | partial | stale | not_configured | unsupported | unavailable
scope: project | slice | nf | instance | round | ue_group
observation_ref / source_refs / source
observed_at / collected_started_at / collected_finished_at
window_start / window_end（時間區間資料）
generation / policy_revision / instance_epochs（適用時）
data / missing_fields / errors / next_queries
```

- status 描述資料可取得程度；健康狀態在 `data` 中逐元件表示。成功讀到「NF 故障」仍是可用觀測。
- 缺少值用 null 與原因，不補零；部份來源故障時保留其他有效分項。
- K8s Ready、應用健康、NRF 已註冊、peer 已連線與實際可傳流量分開表示，不能互相替代。
- QER 設定與接收端 throughput 分開；目前速率不直接視為可用頻寬上限。
- 共享 NF 的 CPU 負載不自行分配給某個 slice；只有具 slice 維度的實際指標才提供 per-slice 負載。
- metrics 顯示採樣時間及視窗；Pod／container／UPF 重啟後不把兩個 epoch 的 counter 直接相減。樣本不足的 p95／趨勢保持未確認。
- 未建立可量測關係的兩個 NF，不以 Service／Endpoint 或單一開放 port 推定 peer 通訊健康。

### 快照一致性

同一次規劃使用 observation reference 連結各來源；保留每項實際時間與採集跨度，不假稱原子快照。後續查詢若發現 generation、cohort、NF instance、UPF epoch 或 policy revision 改變，回報變更並重新觀測。

慢速詳細查詢仍可供診斷，不能讓過期資料直接成為政策寫入依據；Validator 在執行前獨立核對新鮮度與原生身分。

## 5. 目前可重用的程式與缺口

以下是本次程式盤點，不代表 live 已配置或 tool 已接通。

| 資料 | 現有基礎 | 設計中的接入／缺口 |
| --- | --- | --- |
| AMF／SMF／UE／RAN／UPF 身分與狀態 | `evidence/collector.py`、`integrations/oam.py`、`runtime/ue.py` | 包裝成只讀投影，保留來源與限制；查詢不能隱含觸發主動 probe |
| 跨 slice 的日常原生觀測 | `evidence/daily_native_observation.py` | 可用作摘要來源；依實際 RAN backend 啟用，保留 observation-only／per-UE binding 限制 |
| 原生 UPF QER／PDR | `policy/group_qer_provider.py` | 擴充 Planner 可讀的摘要，保留 Validator 的獨立讀回；不能把全系統觀測當成本 round 的操作權限 |
| 本輪實際流量與群組 | `agents/native_observation.py`、round ledger／batch receipts | 封裝 metrics 與趨勢查詢，避免把 ping 成功視為 throughput |
| K8s 資源與事件 | `runtime/kubeadm.py` 的專案 context／namespace 存取基礎 | 補統一 Node／workload／event reader；CPU／記憶體須確認 Metrics API、exporter 或其他實際來源 |
| NF inventory、SBI 與請求指標 | 既有部分 OAM 與部署資料 | 補 NRF／NF 對應與標準化健康、錯誤計數、延遲 reader；目前沒有本次確認的全 NF 統一 metrics reader |
| 封包路徑／CPU throttling | `evidence/network_telemetry.py`、`network_telemetry_cli.py`、`network_telemetry_bundle.py` | 已有解析／採集基礎，尚需對應當前環境與可用權限；KVM／QEMU 特定資料在 WSL 不適用時回 unsupported |
| 歷史與 lessons | 現有 journal／`ValidatedMemory` | 加入帶時間與來源的趨勢索引、跨 round 相似情境檢索 |

`runtime/local_kubernetes.py` 是既有 kind profile；目前 kubeadm 的 tools 必須綁定 kubeadm runtime，不能直接挪用該 profile 的 context、slice 配置或示意拓撲。

每個 reader 啟動時註冊實際能力；有程式但未配置連線時回 `not_configured`，部署不支援時回 `unsupported`。缺少 metrics-server／Prometheus／NF instrumentation 時，不能宣稱已有對應即時指標。

## 6. Tool 回傳與上下文成本

- 摘要包含異常、關鍵數值、來源及下一步可查的 references；完整原始證據留在本地。
- 同一觀測的 K8s／NF／slice 查詢重用讀取結果與快取，避免各 tool 重複掃所有 Pods 或 NF。
- 對 logs 限定 instance、時間與筆數，遮蔽憑證／認證向量／訂閱金鑰及真實用戶身分。
- 對 counter／趨勢先取同一 epoch 的既有資料；主動補採樣交由受控 collector 排程，計入資源與時間預算。
- Role×phase 的 allowlist 同時在模型綁定與實際執行檢查；這些查詢不開放網路變更能力。

## 7. 新增驗收項目

1. K8s Ready，但 SMF 業務失敗：Planner 能查到不同層的狀態，不能只根據 Pod Ready 提案。
2. 單 slice 退化：能沿 topology 找到其 UPF／N6 與共享 NF，並定向查資源／事件。
3. 一個 NF 有多個 instance：保留各 instance 狀態；部分故障不能被平均值隱藏。
4. 註冊／認證／PDU 失敗：依真實原因碼與時間窗回報；沒有分母不計算錯誤率。
5. CPU／延遲來源未配置、資料過期、部分 reader timeout：明確標示，其他有效觀測仍可讀。
6. 查詢跨越 Pod／UPF 重啟：偵測 epoch 變更；不拼接錯誤 counter 或沿用舊提案。
7. 已有 100 UE、本輪 15 UE：全域負載摘要與本 round metrics 分開；未選定 85 UE 不啟動新 probe／流量。
8. 有 QER 安裝但沒有接收端後測：安裝可確認，QoS 效果保持未確認。
9. 相同底層快照多次查詢不重複採集；大 inventory／log／trend 支援上限與分頁。
10. 越權目標、任意命令、敏感 log、其他專案資料不能由 Planner tools 取得。

22 項工具已加入 `agents/observations.py` 並有離線 regression。未安裝新 metrics 元件或執行 live 觀測；未配置欄位仍明示缺失，不代表設計表中的所有資料來源已接通。
