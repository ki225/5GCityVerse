# Delta for On-Prem Session Verification

## Purpose

定義 5GCityVerse 如何以核心網、資料面與逐 UE N6 封包證據判定成功，確保顯示數值來自真實 registration 和 PDU Session，而不是後端推算或合成。

## ADDED Requirements

### Requirement: 逐 UE 核心網證據鏈

Verifier SHALL 為有效 generation 的每個 SUPI 關聯 UERANSIM UE、AMF registration、SMF PDU Session、指定 UPF tunnel、PDU IP 與 slice，缺少任一必要關聯時該 UE MUST 不得計為 established。

#### Scenario: 完整證據鏈

- **WHEN** 某 UE 已完成 registration、PDU Session 與 UPF tunnel 建立
- **THEN** verifier SHALL 回傳同一 SUPI/session 的各項來源證據
- **AND** PDU IP SHALL 位於要求 slice 的 pool

#### Scenario: Registration 成功但無 PDU Session

- **WHEN** AMF 存在 UE registration 但 SMF 找不到對應 PDU Session
- **THEN** registered 可增加
- **AND** pduEstablished 與 established MUST 不得增加

### Requirement: 每個 UE 通過真實 N6 流量

每個 UE MUST 從自己的 UERANSIM TUN interface，以其 PDU IP 經指定 UPF 到達對應 N6 endpoint，並至少完成一次 request/reply 後才能計入 trafficVerified。

#### Scenario: 1000 UE 流量驗證

- **GIVEN** generation 要求 1000 UE
- **WHEN** 執行完成驗收
- **THEN** SHALL 保存 1000 筆可關聯到 SUPI、TUN interface、PDU IP、slice、endpoint 與時間的成功流量證據
- **AND** 不得以抽樣結果代表未測試的 UE

#### Scenario: Backend 無法到達 N6 但 UE 可以

- **WHEN** backend 自身可產生測試數據但 UE TUN path 未成功
- **THEN** trafficVerified MUST 維持失敗
- **AND** backend 產生的 bytes、latency 或成功旗標不得代替 UE probe

### Requirement: 精確完成與穩定窗口

Generation SHALL 只在 requested、allocated、registered、pduEstablished、trafficVerified 完全相等，failed 為零，且狀態連續穩定至少 60 秒後成為 established。

#### Scenario: 部分成功

- **GIVEN** requested 為 1000 且只有 997 個 UE 完成全部證據
- **WHEN** 前端查詢狀態
- **THEN** 系統 SHALL 顯示 `997/1000` 或等價精確數字
- **AND** generation MUST NOT 成為 established

#### Scenario: 穩定窗口內 session 消失

- **GIVEN** 所有計數一度相等但尚未維持 60 秒
- **WHEN** 任一 PDU Session 消失
- **THEN** 穩定計時 SHALL 重設
- **AND** generation SHALL 回到 degraded 或相應進行中狀態

### Requirement: 證據不可用時 fail closed

任一必要 NF 或資料面 evidence source 不可查詢時，系統 SHALL 回報 `verification_unavailable`，不得從要求數量、Pod replicas 或不具 UE identity 的 log 推算成功數。

#### Scenario: AMF evidence adapter 不相容

- **WHEN** runtime 版本使 AMF evidence adapter 無法取得必要欄位
- **THEN** generation SHALL 回報 verification_unavailable
- **AND** registered MUST 不得以 requested 值替代

### Requirement: 狀態 API 提供來源與時間

API 與 WebSocket SHALL 對整體及每個 slice 回傳 requested、allocated、registered、pduEstablished、trafficVerified、failed、generation ID、狀態、觀測時間與 evidence source。

#### Scenario: 前端接收狀態更新

- **WHEN** generation 從 registering 進入 establishing_pdu
- **THEN** WebSocket SHALL 傳送新的精確計數、generation ID 與觀測時間
- **AND** 前端 SHALL 忽略較舊 generation 的遲到更新
