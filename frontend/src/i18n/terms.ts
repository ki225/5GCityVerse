import type { ContinuityRequirement } from '../services/intent/cityDemandWorkspace'

export const terms = {
  noPods: '尚無網元觀測紀錄', staleRecord: '上次紀錄 · 狀態待更新', noWindows: '尚無歷史量測窗口',
  compareUnavailable: '缺少可比較的窗口或量測', legacySession: '歷史連線紀錄', noPolicy: '尚無應用政策紀錄',
  noMembers: '本頁尚無已確認成員', noAfter: '尚無修改後量測', noPlan: '尚無已核對的配置計畫',
  keepConfig: '維持既有配置', noResourceEvidence: '尚無資源證據', decisionObserved: '決策觀測時間',
  noRejectionValues: '尚無拒絕數值', checkDefinition: '請檢查服務目標、核准政策與資源預算。',
  noSessionBreakdown: '尚無逐 UE 分配資料', noFresh: '量測待更新',
  partialApplied: '部分套用', checkActual: '結果待核對', pageLimit: '已達分頁上限，可依需求 ID 查詢。',
  latestMet: '最近回報達標', operationPending: '操作待確認', recoveryRequired: '需要恢復處理',
  mapTitle: '城市網路地圖', mapSettings: '地圖設定', mapLayers: '地圖圖層', legend: '地圖圖例',
  links: '連線', status: '狀態', labels: '標籤', gnb: 'gNB', facility: '機房', connected: '已連線',
  unbound: '觀測未綁定目前城市，站點狀態未知', zoomIn: '放大地圖', zoomOut: '縮小地圖', resetView: '重設地圖視角',
  info:'進度',success:'完成',warning:'注意',error:'錯誤', expected:'預期', servingGnb:'服務 gNB', servingGnbAuto:'自動(依接入模式)', locked:'需求已鎖定',saved:'需求已保存',timeline:'事件時間線',noActivity:'尚無執行事件',
  readOperation:'重查原操作', raw:'原始回報', follow:'跟隨最新', copy:'複製紀錄', copied:'已複製', stopLog:'資源釋放',
  save: '保存', start: '啟動情境', retry: '重試', reconcile: '核對原請求', stop: '停止', stopping: '停止中', retryRelease: '重試釋放',
  freeze: '鎖定需求', submit: '送出需求', result: '情境結果',
  events: '紀錄', bootstrap: '網路啟動', startup: '情境啟動', admission: '需求處理', connection: 'UE 連線',
  technical: '技術詳情', noEvents: '尚無事件', formal: '需求執行', measured: '已量測需求', rate: '合計接收速率',
  node: '節點詳情', position: '位置', category: '類型', replicas: '就緒副本', functions: '網路功能', podDetails: 'Pod 明細',
  allocation: '分配狀態', available: '可分配', allocated: '已分配', unavailable: '無法分配', baseStation: '連線基地台',
  unlocated: '未定位', close: '關閉', noScenario: '尚無進行中的情境', nextDemand: '建立下一情境需求', nextDemandWait: '情境結束並釋放資源後才能建立下一情境', failedStage: '未完成',
  ue: 'UE', trafficType: '流量類型', sendRate: '發送速率', serviceQuality: '服務品質',
  continuity: '連線保持', lockDemand: '鎖定需求', emptyDemand: '尚未建立需求',
  placeUe:'新增 UE', editUe:'編輯 UE', add:'加入', cancel:'取消', remove:'移除', service:'服務',
  limitReached:'已達需求上限', limitUnknown:'上限未知', noUnusedUe:'沒有可用 UE', localPosition:'位置未被採用', demandCount:'項需求',
  aiAutoNote:(max:number|null,cycle?:number)=>'送出後 AI 會自動開始,不需要手動啟動;每輪先量測再調整網路,'+(max?'最多跑 '+max+' 輪':'會連續跑數輪')+(cycle?'(目前第 '+cycle+' 輪)':'')+',結束後流量仍持續。',resultEnded:'已結束',resultEndedHint:'情境已停止,以下是最後一輪的結果與圖表',cleanupRetrying:(attempt:number)=>'清理重試中'+(attempt>0?'(第 '+attempt+' 次)':''),insufficientData:'資料不足',insufficientDetail:(rate:number,probes:number)=>'吞吐量 '+rate+' 筆、回應 '+probes+' 筆',startDisabledPrefix:'無法啟動:',startNeedSave:'需先按「保存」,才能啟動情境',startPending:'處理中,請稍候',startOverLimit:'需求數量超過上限,請先刪除部分需求',startUncertain:'上一次操作結果未確認,請先按「核對」',startAlreadySubmitted:'這份需求已送出;要再跑一次,請先修改需求並按「保存」', placeOnInfra:'這裡是機房或基地台(含名稱),不能放置 UE;請點旁邊的空地',placeOutside:'超出地圖範圍,不能放置 UE', basic:'基本', priority:'優先級', priorityHigh:'高', priorityNormal:'一般', priorityLow:'低', highQuality:'高品質', apply:'套用',
  addDemand: '新增 UE 需求', refresh: '重新整理', loading: '載入中', loadFailed: '無法載入城市設定',
  failed: '操作失敗', demandHistory: '需求紀錄', receiverRate: '接收速率',
} as const

export const continuityLabels: Record<ContinuityRequirement,string> = {
  嚴格連線保持: '必須保持連線', 僅觀測連線狀態: '只觀察',
}

export const siteNames: Record<string,string> = {central:'中心機房',distributed:'區域機房',edge:'邊緣機房',ran:'基地台'}

export const actionLabels: Record<string,string> = {
  hold: '維持現狀', scale_nf: '調整核心網元副本', reattach_ue: 'UE 重新附著', deploy_gnb: '啟用 gNB',
  steer_session: '切換 UPF', deploy_upf: '啟用 UPF', drain_upf: '排空 UPF',
  update_qos: '調整流量政策', resize_nf: '調整網元運算容量', add_upf: '增加資料轉送網元', place_nf: '配置網元位置',
  place_application: '部署應用服務', assign_sessions: '分配網路連線', establish_sessions: '建立網路連線',
  reestablish_sessions: '重建網路連線', bind_application_endpoint: '切換應用服務路徑',
  drain_application_endpoint: '排空原應用路徑', drain_and_remove: '排空並釋放資源', start_service_flows: '啟動服務流量',
  provision_node: '配置基礎節點', remove_application: '移除應用服務', drain_application: '排空應用服務', stop_service_flows: '停止服務流量',
}

const bootstrapReasons: Record<string,string> = {
  'bootstrap-incomplete': 'UE 註冊未完成', 'no-ues': '無 UE', 'await-scenario-demand': '等待需求',
  'infrastructure-observed': 'UE 註冊未完成', 'bootstrap-prerequisite-missing': '缺少啟動設定',
  'await-initial-bootstrap': '等待部署', 'await-owned-resource-readback': '等待確認資源',
  'scenario-owns-resources': '情境使用中', 'bootstrap-observation-stale': '網路狀態已過期',
  'bootstrap-scope-missing-or-changed': '城市設定已變更', 'bootstrap-census-incomplete': '等待網路檢查',
  'bootstrap-census-count-mismatch': 'UE 數量待核對', 'not_configured:city-catalog': '缺少城市設定',
  'not_configured:bootstrap-observation-missing': '等待網路狀態',
}

export function bootstrapReason(code: string) {
  return Object.prototype.hasOwnProperty.call(bootstrapReasons, code) ? bootstrapReasons[code] : '網路狀態待確認'
}

const workspaceMessages:Record<string,string>={
  EVIDENCE_UNAVAILABLE:'稍後重試', EVIDENCE_CONFLICT:'資料已變更，請重新讀取',
  MANUAL_INTERVENTION_REQUIRED:'需人工處理：證據不一致',
  'draft.position_invalid':'需求位置無效',
  'draft.position_out_of_bounds':'位置超出城市範圍',
  'draft.position_conflict':'同一 UE 的位置不一致',
  'draft.version_conflict':'草稿版本已變更，請重新整理並確認需求。',
  draft_detached:'原草稿已變更或不存在。本機修改已保留，按「保存」會建立新草稿。',
  city_definition_changed:'城市配置已變更；保留需求，但不能以舊版本送出。',
  scenario_demands_not_editable:'請重新整理，或建立下一個情境。',
  save_demands_before_freeze:'請先保存全部變更，再鎖定需求。',
  frozen_demands_required:'需先保存並鎖定全城需求。',
  traffic_rate_out_of_catalog_range:'發送速率超出流量類型的範圍。',
  traffic_rate_not_editable:'此流量類型不允許修改發送速率。',
  service_not_entitled:'所選 UE 未被授權使用此服務。',
  unknown_outcome_retry_exact_request:'前次寫入結果未知，請使用原請求核對，不可建立新請求。',
  admission_not_ready:'需求尚未受理', startup_not_confirmed:'尚未確認啟動結果',
  workspace_request_failed:terms.failed,
  'draft.definition_incomplete':'系統品質或連線保持定義尚未完整，需求仍保留為可編輯草稿。',
  'draft.startup_position_missing':'情境來源尚未提供參與 UE 的座標；需修正系統情境資料。',
  'draft.startup_mapping_not_configured':'系統尚未配置服務與情境啟動對應。',
  'draft.startup_commission_not_configured':'執行環境尚未設定。',
  'draft.startup_traffic_unsupported':'目前執行器不支援所選流量模式。',
  'draft.startup_application_unsupported':'目前執行器不支援所需應用設定。',
  'draft.startup_rate_not_representable':'所選速率無法由目前執行器精確執行。',
  'draft.startup_source_changed':'系統情境來源已變更，不能以不同來源啟動已鎖定需求。',
  'draft.startup_source_conflict':'情境來源與鎖定需求不一致；未送出啟動。',
  'draft.source_manifest_unavailable':'此歷史鎖定需求沒有完整啟動來源；可建立新情境需求。',
  service_demands_over_limit:'需求數超過上限；請先移除多餘需求。',
  service_demands_limit:'需求數超過畫面可處理的上限。',
  'scenario.demand_exceeds_application_slots':'需求數超過可用的流量名額。',
  'scenario.ai_receiver_demand_required':'AI 管理情境至少需要一項接收端需求。',
  'scenario.runtime_unavailable':'城市執行服務目前無法使用。',
  'scenario.policy_removed':'此決策策略已移除，請重新整理頁面後以多代理協商送出。',
  'intent.incomplete':'請填寫 UE、服務、流量設定、傳送速率、品質與連線要求。',
  'intent.invalid_rate':'請確認傳送速率可換算為正整數 bps。',
  'intent.unsupported_clause':'有無法解讀的條件，請依例句格式逐項填寫。',
  'intent.duplicate_field':'請移除重複的需求欄位。',
  'intent.group_mismatch':'指定的 UE 群組與需求不一致。',
  'intent.outside_area':'UE 缺少位置或超出指定區域。',
  'intent.outside_admission_window':'目前不在允許啟動的時段。',
  'intent.contract_changed':'已確認的條件不可直接修改，請重新預覽並建立新草稿。',
  'intent.receiver_exceeds_sender':'接收端目標超過指定的傳送速率。',
  execution_pipeline_not_commissioned:'執行資源尚未配置完成，無法確認可行性。',
  'intent.recommendation_pending':'原速率不符合可用範圍或步進，請確認是否接受建議。',
  'intent.stale_recommendation':'建議已變更，請重新預覽後再確認。',
  'system.locked_by_ai':'AI 正在調整網路,完成後才能編輯。',
  'system.not_editing':'目前情境不在編輯中,請等待狀態更新。',
  'system.state_changed':'系統狀態已變更,請確認最新狀態後再送出。',
  'system.mode_unsupported':'目前只支援整輪取代。',
  'draft.serving_gnb_conflict':'同一 UE 的服務 gNB 不一致。',
  'draft.serving_gnb_not_deployed':'所選 gNB 尚未部署。',
  'draft.serving_gnb_service_unsupported':'所選 gNB 不支援此 UE 的全部服務。',
  'draft.serving_gnb_unavailable':'目前無法選擇 gNB。',
}

/** System state wording shown by the banner and the draft diff. */
export const systemTerms={
  unknown:'系統狀態未知,暫時不能編輯或送出', stale:'與後端的連線已中斷,畫面不顯示舊狀態',
  notEditing:'目前情境不在編輯中', replaceBanner:'送出會結束目前情境並重新啟動全部 UE',
  editingFirst:'情境編輯中:可在地圖放置 UE、設定預期行為與服務 gNB,送出後才會產生流量',
  diffTitle:'與目前情境的差異', diffNone:'內容與上一輪相同,但送出仍會整輪重啟',cleanupBlocked:'資源清理受阻,可按「重試釋放」再試一次',failedRecoverable:'情境啟動失敗,可按「停止」結束並回到編輯', diffBaseUnknown:'基準未知',
  diffAdded:'新增', diffRemoved:'移除', diffModified:'修改', diffUnchanged:'無變化',
  diffReattach:'⚠ 重新接入', diffInterrupt:'會中斷此 UE 流量(非 handover)', diffRestartAll:'整輪重啟,所有 UE 中斷',
  fieldNames:{serviceId:'服務',traffic:'流量',qualityLevel:'服務品質',priority:'優先級',continuityRequirement:'連線保持',position:'位置'} as Record<string,string>,
}

const slotReasons: Record<string, string> = {
  not_commissioned: '尚未部署', observation_sources_unconfigured: '未設定部署檔', observation_sources_invalid: '部署檔無法讀取',
  slots_mismatch_city_definition: '部署與城市定義不一致', no_city: '尚無城市',
}
export function slotReasonMessage(code: string) {
  return Object.prototype.hasOwnProperty.call(slotReasons, code) ? slotReasons[code] : '原因不明'
}
export function workspaceMessage(code: string) {
  return Object.prototype.hasOwnProperty.call(workspaceMessages, code) ? workspaceMessages[code] : terms.failed
}

const serviceNames:Record<string,string>={embb:'行動寬頻'}
export function serviceName(id:string,index:number){
  return serviceNames[id] ?? (/[^\x00-\x7f]/.test(id)?id:`服務 ${index+1}`)
}
export function trafficName(protocol:string,direction:string,index:number){
  const directions:Record<string,string>={dl:'下載',downlink:'下載',ul:'上傳',uplink:'上傳',bidirectional:'雙向'}
  return [terms.trafficType+' '+(index+1),directions[direction.toLowerCase()],['tcp','udp'].includes(protocol.toLowerCase())?protocol.toUpperCase():''].filter(Boolean).join(' · ')
}


export function positionText(point?:{x:number;y:number}, source?:'demand'|'bootstrap') {
  const label=source==='demand'?'已指定位置':source==='bootstrap'?'原固定位置':''
  return point ? `${label && label+' '}(${Number(point.x.toFixed(2))}, ${Number(point.y.toFixed(2))}) m` : terms.unlocated
}
