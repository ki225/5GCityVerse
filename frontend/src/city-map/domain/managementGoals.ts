import type { ServiceDemand } from '../../services/intent/cityDemandWorkspace'

export type GoalMetric = 'rtt' | 'loss' | 'throughput'
export type GoalObjective = 'quality' | 'cost' | 'balanced'
export type GoalTarget = { demandId: string; metric: GoalMetric; threshold: number; limit?: number; priority: number }
export type ManagementGoalsValue = {
  targets: GoalTarget[]; objective: GoalObjective; allowScaling: boolean; allowReconnect: boolean; maxDecisions: number
  // TS 23.501 §5.7.2.6 (Aggregate Bit Rates): Session-AMBR 由該 PDU Session 的所有 non-GBR QoS Flow 共用。
  // 本機策略：已停用的直接 QER 實驗欄位，只供讀取舊紀錄；不得再寫入，也不轉為 PCF 授權。
  sessionAmbrKbps?: { uplink: number; downlink: number }
  qosPolicy?: QosPolicy
  initialUpfSelection?: 'fixed' | 'agent'
  // 本機策略：啟動前增開一台備援 UPF 的另行同意（UPF 選擇見 TS 23.501 §6.3.3），含清理時重新註冊其上的 UE。
  allowStartupUpf?: true
}

// 使用者明確授權一次 PCF 政策嘗試：PCC rule（TS 23.503 §6.3.1）或 Session-AMBR（TS 23.503 §6.4）。
// 欄位名稱、設定檔名稱與觸發條件是本機契約。5QI 對應與 GBR 資源類型見 TS 23.501 §5.7.4、Table 5.7.4-1。
export const qosProfiles = {
  data: { label: '一般數據', fiveQi: 9, gbr: false }, interactive: { label: '互動', fiveQi: 7, gbr: false },
  voice: { label: '語音', fiveQi: 1, gbr: true }, conference: { label: '視訊會議', fiveQi: 2, gbr: true },
  gaming: { label: '即時遊戲', fiveQi: 3, gbr: true }, stream: { label: '緩衝串流', fiveQi: 4, gbr: true },
  // TS 23.501 §5.7.2.6: 只調整 Session-AMBR，不建立專屬 QoS Flow。
  session: { label: '僅調整 Session-AMBR', fiveQi: 9, gbr: false },
}
export const qosTriggers = { afterBaseline: '取得基準量測後套用', onViolation: '僅在基準未達標時套用', onContention: '受保護需求持續未達標時套用' }
export const qosControllers = { fixed: '固定規則：持續未達標即套用您設定的上限', agent: '模型決定：只能原值套用您同意的上限，或維持不變' }
export type QosRates = { ul: number; dl: number }
export type QosPolicy = {
  profile: keyof typeof qosProfiles; maxKbps: QosRates; allowGbr: boolean; gbrKbps?: QosRates; trigger: keyof typeof qosTriggers
  // 僅 onContention（多 UE 保護）使用。
  targetDemandId?: string; protectedDemandId?: string; controller?: keyof typeof qosControllers
  // 本機策略：另行同意的第二上限，僅模型決定模式可用。
  retryMaxKbps?: QosRates
  // 本機策略：另行同意模型在量測證據符合時，不經第一上限直接選第二上限。
  allowDirectRetryCap?: true
  allowPathTrial?: true
  // TS 23.501 §5.7.4、Table 5.7.4-1: 非 GBR 備選。存在即同意模型在單一需求擇一（本機策略），沿用 maxKbps。
  agentAlternative?: 'data' | 'interactive'
}
// 本機策略：速率上限。
export const qosRateMax = { maxKbps: 100_000, gbrKbps: 20_000 }

export function qosRateText(pair: QosRates | null, direction?: string | null) {
  if (!pair) return '沒有紀錄'
  const ul = `上行 ${Number.isFinite(pair.ul) ? pair.ul : '未填'}`
  const dl = `下行 ${Number.isFinite(pair.dl) ? pair.dl : '未填'}`
  switch (direction?.toUpperCase()) {
    case 'UL': case 'UPLINK': return `${ul} kbps`
    case 'DL': case 'DOWNLINK': return `${dl} kbps`
    default: return `${ul}／${dl} kbps`
  }
}

export function qosPolicySummary(policy: QosPolicy, direction?: string, demands: ServiceDemand[] = []) {
  if (policy.trigger === 'onContention') {
    const name = (id?: string) => demands.find(row => row.demandId === id)?.ueId ?? '未選擇'
    return `限制背景 ${name(policy.targetDemandId)}、保護 ${name(policy.protectedDemandId)}・${
      policy.controller === 'agent' ? '模型決定套用或維持' : '固定套用'}・最大${qosRateText(policy.maxKbps)}${
      policy.allowPathTrial ? '・撤銷經驗證後可試用一次其他 UPF' : policy.retryMaxKbps ? `・另同意第二上限${qosRateText(policy.retryMaxKbps)}${policy.allowDirectRetryCap ? '・允許 AI 直接選第二上限' : ''}` : ''}`
  }
  const rates = `最大${qosRateText(policy.maxKbps, direction)}`
  const gfbr = policy.gbrKbps ? `・GFBR ${qosRateText(policy.gbrKbps)}` : ''
  const alternative = policy.agentAlternative
    ? `・AI 備選政策：${qosProfiles[policy.agentAlternative].label}（非 GBR、同一最大速率，也可維持不變）` : ''
  return `${qosProfiles[policy.profile].label}・${qosTriggers[policy.trigger]}・${rates}${gfbr}${alternative}`
}

export const hasKey = <T extends object>(table: T, key: PropertyKey): key is keyof T => Object.prototype.hasOwnProperty.call(table, key)

/** 與後端相同的限制。需求數量與互斥是本機策略；bidirectional 僅在呼叫端知道流量方向時傳入。 */
export function qosPolicyErrors(value: ManagementGoalsValue, demands: ServiceDemand[], bidirectional?: boolean): string[] {
  const policy = value.qosPolicy
  if (!policy) return []
  if (!hasKey(qosProfiles, policy.profile)) return ['QoS 設定檔無效。']
  const errors: string[] = []
  const { gbr } = qosProfiles[policy.profile]
  if (!hasKey(qosTriggers, policy.trigger)) errors.push('QoS 政策觸發條件無效。')
  const path = policy.allowPathTrial
  if (path !== undefined && (path !== true || policy.trigger !== 'onContention' || policy.controller !== 'agent'
    || policy.retryMaxKbps || !value.allowScaling || !value.allowReconnect || !(value.maxDecisions >= 2)))
    errors.push('試用 UPF 須另行授權，決策次數上限至少 2，且不可同時選擇第二上限。')
  const exclusive = ((value.allowScaling || value.allowReconnect) && !path) || Boolean(value.sessionAmbrKbps)
  if (policy.trigger === 'onContention') {
    // TS 23.503 §6.3.1: PCC rule 的 MBR。觸發條件、控制方式與背景／受保護需求的組合是本機策略。
    const { targetDemandId: target, protectedDemandId: guarded, controller } = policy
    if (demands.length < 2 || exclusive) errors.push('多 UE 保護需要至少兩項需求，且不可與自動擴充或重新連線並用。')
    if (policy.profile !== 'data') errors.push('多 UE 保護僅支援一般數據設定檔。')
    if (target === guarded || ![target, guarded].every(id => demands.some(row => row.demandId === id)))
      errors.push('請分別選擇要限制的背景需求與要保護的需求（兩個不同的現有需求）。')
    if (!controller || !hasKey(qosControllers, controller)) errors.push('請選擇控制方式。')
  } else {
    if (demands.length !== 1 || exclusive) errors.push('PCF QoS 政策限單一需求，且不可與自動擴充或重新連線並用。')
    if ([policy.targetDemandId, policy.protectedDemandId, policy.controller].some(v => v !== undefined))
      errors.push('此觸發條件不可指定背景或受保護需求。')
  }
  // TS 23.503 §6.3.1: 備選只是另一個 AF 請求候選，仍由 PCF 授權。適用範圍是本機策略。
  const alternative = policy.agentAlternative
  if (alternative !== undefined && (!['data', 'interactive'].includes(alternative) || alternative === policy.profile
    || policy.profile === 'session' || policy.trigger === 'onContention' || demands.length !== 1))
    errors.push('AI 備選政策限單一需求的專屬 Flow 設定檔，且須為不同於主要設定檔的一般數據或互動。')
  // 本機策略：第二上限須另行同意、由模型決定、保留至少兩次決策，且兩方向皆嚴格低於第一上限。
  const retry = policy.retryMaxKbps
  if (retry !== undefined) {
    if (policy.trigger !== 'onContention' || policy.controller !== 'agent' || !(value.maxDecisions >= 2))
      errors.push('第二上限僅限多 UE 保護的模型決定模式，且決策次數上限至少 2。')
    if (![retry.ul, retry.dl].every(n => Number.isInteger(n) && n >= 1 && n <= qosRateMax.maxKbps))
      errors.push(`第二上限須為 1 到 ${qosRateMax.maxKbps} 的整數（kbps）。`)
    else if (!(retry.ul < policy.maxKbps.ul && retry.dl < policy.maxKbps.dl))
      errors.push('第二上限的上行與下行都必須低於第一個上限。')
  }
  // 本機策略：直接選第二上限依附於第二上限同意（其模式與決策次數限制在上面檢查）。
  if (policy.allowDirectRetryCap !== undefined && (policy.allowDirectRetryCap !== true || retry === undefined))
    errors.push('直接選第二上限須另行同意，且須先同意第二上限。')
  if (bidirectional === false && (gbr || policy.profile === 'session'))
    errors.push('GBR 設定檔與 Session-AMBR 需要雙向流量。')
  // TS 23.501 §5.7.2.5: GFBR/MFBR 只適用 GBR QoS Flow；需另行同意是本機策略。
  if (policy.allowGbr !== gbr || (policy.gbrKbps !== undefined) !== gbr)
    errors.push(gbr ? '此設定檔需要保證位元速率，請勾選 GBR 同意並填寫數值。' : '此設定檔不可設定 GBR。')
  for (const [key, text] of [['maxKbps', '最大速率'], ['gbrKbps', '保證速率']] as const) {
    const rates = policy[key]
    if (rates && ![rates.ul, rates.dl].every(n => Number.isInteger(n) && n >= 1 && n <= qosRateMax[key]))
      errors.push(`${text}須為 1 到 ${qosRateMax[key]} 的整數（kbps）。`)
    // TS 24.501 §9.11.4.12、§9.11.4.14。NAS 速率欄位為 16 位元，這裡最高可填 100 Mbps。
    else if (rates && (gbr || policy.profile === 'session') && [rates.ul, rates.dl].some(n => n > 65535 && n % 4 !== 0))
      errors.push(`${text}超過 65535 kbps 時，請填入 4 的倍數，才能以 NAS 精確傳送。`)
  }
  if (policy.gbrKbps && (policy.gbrKbps.ul > policy.maxKbps.ul || policy.gbrKbps.dl > policy.maxKbps.dl))
    errors.push('保證速率不可高於同方向的最大速率。')
  return errors
}

// 以下範圍與組合限制是本機策略，非 3GPP 規範。
export const sessionAmbrRange = { min: 100, max: 100_000 }
export const validSessionAmbrRate = (n: unknown) =>
  typeof n === 'number' && Number.isInteger(n) && n >= sessionAmbrRange.min && n <= sessionAmbrRange.max
export const sessionAmbrAllowed = (value: Pick<ManagementGoalsValue, 'allowScaling' | 'allowReconnect'>, demandCount: number) =>
  demandCount === 1 && !value.allowScaling && !value.allowReconnect

export function withoutLegacyRate(value: ManagementGoalsValue): ManagementGoalsValue {
  const { sessionAmbrKbps: _, ...goals } = value
  return goals
}

export const emptyManagementGoals: ManagementGoalsValue = { targets: [], objective: 'balanced', allowScaling: true, allowReconnect: true, maxDecisions: 5 }

export const observationOnly = (goals?: ManagementGoalsValue) =>
  !goals || !(goals.allowScaling || goals.qosPolicy || goals.initialUpfSelection || goals.sessionAmbrKbps)

// A new scenario keeps service goals, never a previous run's network action.
export const freshGoals = ({ targets, objective, maxDecisions }: ManagementGoalsValue): ManagementGoalsValue =>
  ({ ...emptyManagementGoals, targets, objective, maxDecisions })

export const metricLabels: Record<GoalMetric, string> = { rtt: '往返延遲', loss: '封包遺失率', throughput: '吞吐量' }
export const objectiveLabels: Record<GoalObjective, string> = { balanced: '品質與成本兼顧', quality: '品質優先', cost: '成本優先' }
export const metricUnits: Record<GoalMetric, { unit: string; scale: number; comparator: string }> = {
  rtt: { unit: 'ms', scale: 1, comparator: '≤' }, loss: { unit: '%', scale: 0.01, comparator: '≤' }, throughput: { unit: 'Mbps', scale: 1e6, comparator: '≥' },
}
export const formatGoal = (metric: GoalMetric, value: number) =>
  `${Number((value / metricUnits[metric].scale).toFixed(6))} ${metricUnits[metric].unit}`

// 本機策略：唯一可同時授權「啟動前增開」與「多 UE 保護」的組合。先於建立 PDU Session 時選 UPF（TS 23.501 §6.3.3），
// 仍有爭用才由 PCC rule 限速（TS 23.503 §6.3.1）；執行中不擴充、不重新連線。
export function startupWithProtection(value: ManagementGoalsValue, demands: ServiceDemand[]) {
  const policy = value.qosPolicy
  if (value.allowStartupUpf !== true || policy?.trigger !== 'onContention') return false
  const [target, guarded] = [policy.targetDemandId, policy.protectedDemandId].map(id => demands.find(row => row.demandId === id)?.ueId)
  return (value.initialUpfSelection === 'agent' || value.initialUpfSelection === 'fixed') && policy.controller === value.initialUpfSelection
    && value.allowScaling === false && value.allowReconnect === false && policy.allowPathTrial === undefined
    && value.maxDecisions >= (policy.retryMaxKbps === undefined ? 2 : 3)
    && Boolean(target && guarded && target !== guarded)
}

export function validateGoals(value: ManagementGoalsValue, demands: ServiceDemand[], bidirectional?: boolean): string[] {
  const errors: string[] = qosPolicyErrors(value, demands, bidirectional)
  const seen = new Set<string>()
  value.targets.forEach((target, i) => {
    const demand = demands.find(row => row.demandId === target.demandId)
    const name = `第 ${i + 1} 項目標（${demand?.ueId ?? '需求已移除'}・${metricLabels[target.metric]}）`
    if (!demand) errors.push(`${name}指向不存在的需求，請刪除或改選。`)
    const key = JSON.stringify([target.demandId, target.metric])
    if (seen.has(key)) errors.push(`${name}重複；同一需求的同一指標只能有一項。`)
    seen.add(key)
    const valid = (n: number) => Number.isFinite(n) && (target.metric === 'loss' ? n >= 0 && n <= 1 : n > 0)
    if (!valid(target.threshold)) errors.push(`${name}的目標值無效。`)
    if (target.limit !== undefined) {
      if (!valid(target.limit)) errors.push(`${name}的最差可接受值無效。`)
      else if (target.metric === 'throughput' ? target.limit > target.threshold : target.limit < target.threshold)
        errors.push(`${name}的最差可接受值不可比目標值更嚴格（應${target.metric === 'throughput' ? '不高於' : '不低於'}目標值）。`)
    }
    if (!Number.isInteger(target.priority) || target.priority < 1 || target.priority > 5) errors.push(`${name}的優先級須為 1 到 5 的整數。`)
  })
  if (!Number.isInteger(value.maxDecisions) || value.maxDecisions < 1 || value.maxDecisions > 20) errors.push('決策次數上限須為 1 到 20 的整數。')
  if (value.initialUpfSelection && (value.allowScaling || (value.qosPolicy && !startupWithProtection(value, demands)) || value.sessionAmbrKbps))
    errors.push(value.allowStartupUpf && value.qosPolicy?.trigger === 'onContention'
      ? '先分配新連線併用多 UE 保護時：兩者控制方式須相同、兩項需求須屬不同 UE、不可試用其他 UPF，決策次數上限至少 2（含第二上限時至少 3）。'
      : '新連線分配與執行中的網路調整須分別授權實驗。')
  if (value.allowReconnect && !value.allowScaling) errors.push('允許重新連線必須同時允許擴充。')
  if (value.allowStartupUpf !== undefined && (value.allowStartupUpf !== true || !value.initialUpfSelection
    || value.allowScaling || value.allowReconnect)) errors.push('啟動前增開 UPF 僅限新連線分配實驗，且不可授權執行中的調整。')
  return errors
}
