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

export const emptyManagementGoals: ManagementGoalsValue = { targets: [], objective: 'balanced', allowScaling: false, allowReconnect: false, maxDecisions: 5 }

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

export type Statement = {
  ids: string[]; metric?: GoalMetric; num?: number; unit?: string; limit?: number; limitUnit?: string
  priority?: number; comparator?: 'up' | 'low'; hard?: boolean; group?: boolean
}
export type Turn = { value: ManagementGoalsValue; pending: Statement[]; notes: string[]; problems: string[] }

type Kind = 'ue' | 'exceptStart' | 'exceptEnd' | 'noReconnect' | 'noScaling' | 'grant' | 'cost' | 'quality' | 'balanced' | 'decisions'
  | 'priority' | 'limit' | 'up' | 'low' | 'hard' | 'rtt' | 'loss' | 'throughput' | 'value' | 'all' | 'filler'
type Token = { kind: Kind; match: RegExpExecArray }

const no = '(?:不(?:要|可以|可|能|得|准|允許|需要|需)?|禁止|避免)'
const lexicon: Array<[Kind, RegExp]> = ([
  ['ue', '⟦(\\d+)⟧'],
  ['noReconnect', `${no}(?:任何)?(?:重新連線|重連|斷線重連|中斷連線|連線中斷|中斷|斷線)|嚴格連線保持|必須保持連線|保持連線(?:不中斷)?`],
  ['noScaling', `${no}(?:自動)?(?:擴充|擴容|擴展|擴增)(?:資源)?|唯讀|僅觀察|只觀察`],
  ['grant', '(?:允許|可以|同意|授權)(?:自動)?(?:擴充|擴容|擴展|重新連線|重連)(?:資源)?'],
  ['balanced', '(?:兼顧|平衡|均衡)(?:成本(?:與|和|及)品質|品質(?:與|和|及)成本)|(?:成本(?:與|和|及)品質|品質(?:與|和|及)成本)(?:兼顧|平衡|均衡|並重)|兼顧|平衡|均衡'],
  ['cost', '成本(?:優先|最低|為主)|(?:節省|降低|省)(?:網路|部署|營運|資源)?成本|省錢'],
  ['quality', '(?:服務品質|品質|體驗|效能)(?:優先|為主|最重要)'],
  ['decisions', '(?:最多|至多|上限)?\\s*(\\d+(?:\\.\\d+)?)\\s*次(?:決策|調整)|(?:決策|調整)(?:次數)?(?:最多|上限|至多|不超過|為)?\\s*(\\d+(?:\\.\\d+)?)\\s*次?'],
  ['priority', '優先(?:權|級|順序|序|度)?(?:設為|為|是)?\\s*(\\d+)|(最高|最低|高|中|低)(?:度)?優先(?:權|級|度)?|優先(?:權|級|度)?(?:設為|為|是)?(最高|最低|高|中|低)|優先'],
  ['limit', '(?:最差|最糟|最壞)(?:情況下?)?(?:也)?(?:不(?:可|得|能)?(?:超過|高於|低於|少於)|可接受(?:到)?|容忍(?:到)?)?|(?:最多|最高|最低)(?:可以|可|能)?(?:容忍|接受|放寬)(?:到|至)?|(?:可接受|容忍)(?:的)?(?:上限|下限)|(?:可以|可)?放寬(?:到|至)|底線'],
  ['up', '不(?:要|可|得|能)?(?:超過|高於|大於)|低於|小於|少於|最多|至多|最高|以下|以內|內|≤|<=|<'],
  ['low', '不(?:要|可|得|能)?(?:低於|少於|小於)|至少|最少|最低|高於|大於|超過|以上|≥|>=|>'],
  ['hard', '一定|必須|務必|絕對|硬性'],
  ['rtt', '(?:往返)?(?:延遲|時延|延時|[Rr][Tt][Tt]|[Ll]atency|[Pp]ing)(?:時間|值)?'],
  ['loss', '(?:封包)?(?:遺失率|丟包率|掉包率|丟包|掉包|遺失)'],
  ['throughput', '(下載|下行|上傳|上行)?(?:吞吐量|吞吐|傳輸速率|傳送速率|速率|網速|速度|頻寬|[Tt]hroughput)|(下載|下行|上傳|上行)(?!\\s*(?:延遲|時延|封包|丟包|掉包|遺失))'],
  ['value', '(百分之|千分之)\\s*(\\d+(?:\\.\\d+)?)|(\\d+(?:\\.\\d+)?|\\.\\d+)\\s*(毫秒|ms|MS|秒|s(?![A-Za-z])|%|[GgMmKk]?(?:bps|BPS)|[GgMmKk][Bb]/s)?'],
  ['all', '(?:所有|全部|每一?(?:個|台|支)?|各個?)(?:的)?(?:\\s*(?:UE|ue|裝置|設備|服務|需求|使用者))?'],
  ['exceptStart', '除了|除(?=\\s*⟦)'],
  ['exceptEnd', '以外|之外|除外|例外|外'],
  ['filler', '盡可能|盡量|改善|優化|保障|確保|請|幫我|幫|麻煩|我想要|我要|我希望|希望|想要|要求|需要|讓|使|把|將|的|目標|門檻|為|是|要|應該|應|都|也|且|並且|並|而且|同時|另外|還有|以及|和|與|及|、|但是|但|不過|可以|可|盡量|儘量|最好|保持|維持|控制在|控制|達到|達|在|於|設定|設為|設成|改為|改成|調整為|整體|取向|以|其|之|得|喔|啊|吧|謝謝|UE|ue|裝置|設備|[\\s:：()（）「」.]'],
] as Array<[Kind, string]>).map(([kind, source]) => [kind, new RegExp(source, 'y')])

function lex(clause: string): { tokens: Token[]; residue: string } {
  const tokens: Token[] = []
  let residue = '', at = 0
  while (at < clause.length) {
    let found = false
    for (const [kind, pattern] of lexicon) {
      pattern.lastIndex = at
      const match = pattern.exec(clause)
      if (!match) continue
      if (kind !== 'filler') tokens.push({ kind, match })
      at = pattern.lastIndex
      found = true
      break
    }
    if (!found) residue += clause[at++]
  }
  return { tokens, residue }
}

function markUes(text: string, demands: ServiceDemand[]) {
  const ues = [...new Set(demands.map(row => row.ueId))]
  let marked = text
  for (const ue of [...ues].sort((a, b) => b.length - a.length)) {
    const escaped = ue.normalize('NFKC').replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
    marked = marked.replace(new RegExp(`(?<![A-Za-z0-9_])${escaped}(?![A-Za-z0-9_-])`, 'gi'), `⟦${ues.indexOf(ue)}⟧`)
  }
  marked = marked.replace(/(?<![A-Za-z0-9_])ue[\s_-]*0*(\d+)(?![A-Za-z0-9_-])/gi, (raw, digits) => {
    const matches = ues.filter(ue => ue.match(/\d+$/)?.[0].replace(/^0+(?=\d)/, '') === digits)
    return matches.length === 1 ? `⟦${ues.indexOf(matches[0])}⟧` : raw
  })
  return { marked, ues }
}

const priorityWords: Record<string, number> = { 最高: 5, 高: 4, 中: 3, 低: 2, 最低: 1 }
const unique = (list: string[]) => [...new Set(list)]
const complete = (row: Statement) => row.ids.length > 0 && row.metric !== undefined && (row.num !== undefined || row.limit !== undefined)

function merge(pending: Statement[], fresh: Statement[]) {
  const used = new Set<Statement>()
  const rest: Statement[] = []
  const merged: Statement[] = []
  for (const old of pending) {
    const next = fresh.find(row => !used.has(row) && !complete(row)
      && !(old.metric && row.metric && old.metric !== row.metric)
      && !(old.ids.length && row.ids.length && old.ids.join() !== row.ids.join())
      && !(old.num !== undefined && row.num !== undefined)
      && ((!old.ids.length && row.ids.length) || (!old.metric && row.metric) || (old.num === undefined && row.num !== undefined)))
    if (!next) { rest.push(old); continue }
    used.add(next)
    merged.push({ ...old, ...next, ids: next.ids.length ? next.ids : old.ids })
  }
  return [...rest, ...merged, ...fresh.filter(row => !used.has(row))]
}

function normalize(metric: GoalMetric, num: number, unit: string): number | undefined {
  if (metric === 'rtt') return /^(ms|毫秒)$/i.test(unit) ? num : /^(s|秒)$/.test(unit) ? num * 1000 : undefined
  if (metric === 'loss') return unit === '%' || unit === '百分之' ? num / 100 : unit === '千分之' ? num / 1000 : undefined
  const rate = /^([GgMmKk]?)(bps|BPS|[Bb]\/s)$/.exec(unit)
  if (!rate) return undefined
  const scale = { g: 1e9, m: 1e6, k: 1e3, '': 1 }[rate[1].toLowerCase() as 'g' | 'm' | 'k' | '']
  return Math.round(num * scale * (rate[2] === 'B/s' ? 8 : 1))
}

export function understandGoals(input: string, demands: ServiceDemand[], value: ManagementGoalsValue, pending: Statement[]): Turn {
  const problems: string[] = [], notes: string[] = []
  let recognized = false
  const fresh: Statement[] = []
  const next: ManagementGoalsValue = { ...value, targets: value.targets.map(row => ({ ...row })) }
  const objectives = new Set<GoalObjective>()
  const { marked, ues } = markUes(input.normalize('NFKC').replace(/(?<=\d),(?=\d{3}(?!\d))/g, ''), demands)
  const idsOf = (index: number) => demands.filter(row => row.ueId === ues[index]).map(row => row.demandId)
  const allIds = demands.map(row => row.demandId)
  const ueName = (id: string) => demands.find(row => row.demandId === id)?.ueId ?? id
  const show = (text: string) => text.replace(/⟦(\d+)⟧/g, (_, i) => ues[Number(i)]).trim()

  for (const sentence of marked.split(/[。;\n!?]|\.(?=\s|$)/).filter(row => row.trim())) {
    const unknownUe = sentence.match(/(?<![A-Za-z0-9_])ue[\s_-]*\d[A-Za-z0-9_-]*/gi)
    if (unknownUe) { problems.push(`目前需求中找不到或無法唯一辨識：${unknownUe.join('、')}。請使用現有 UE 編號。`); continue }
    const rows: Statement[] = []
    const excluded: string[] = []
    let scope: string[] = [], group = false, mentioned = false, settings = false, lastTarget: Statement | undefined

    for (const clause of sentence.split(',').filter(row => row.trim())) {
      const { tokens, residue } = lex(clause)
      if (residue.trim()) { problems.push(`看不懂「${show(clause)}」中的「${show(residue)}」，請換個說法或改用下方表單。`); continue }
      recognized ||= tokens.length > 0
      const own: Statement[] = []
      let current: Statement | undefined
      let comparator: 'up' | 'low' | undefined
      let limiting = false, scoped = false, scopeUsed = false, hard = false, objective = false

      const skip = new Set<number>()
      tokens.forEach((token, i) => {
        if (token.kind !== 'exceptStart' && token.kind !== 'exceptEnd') return
        if (skip.has(i)) return
        let found = 0
        const step = token.kind === 'exceptStart' ? 1 : -1
        for (let j = i + step; tokens[j]?.kind === 'ue'; j += step) {
          skip.add(j); found++
          excluded.push(...idsOf(Number(tokens[j].match[1])))
        }
        if (token.kind === 'exceptStart') {
          let j = i + 1
          while (tokens[j]?.kind === 'ue') j++
          if (tokens[j]?.kind === 'exceptEnd') skip.add(j)
        }
        if (!found) problems.push(`「${show(clause)}」的例外對象不明確，請用「UE 編號＋除外」說明。`)
      })

      const add = (row: Statement) => { own.push(row); rows.push(row); scopeUsed = true; return row }
      tokens.forEach((token, i) => {
        const { kind, match } = token
        if (skip.has(i) || kind === 'exceptStart' || kind === 'exceptEnd') return
        if (kind === 'ue' || kind === 'all') {
          if (!scoped || scopeUsed) { scope = []; group = false; scoped = true; scopeUsed = false; current = undefined }
          mentioned = true
          scope = unique([...scope, ...(kind === 'all' ? allIds : idsOf(Number(match[1])))])
          group ||= kind === 'all'
          own.filter(row => !row.ids.length).forEach(row => { row.ids = scope; row.group = group })
        } else if (kind === 'noReconnect') {
          next.allowReconnect = false; settings = true
          notes.push('不重新連線的限制套用於整個實驗。')
        } else if (kind === 'noScaling') {
          next.allowScaling = false; next.allowReconnect = false; settings = true
          notes.push('不允許擴充：管理代理僅能讀取與觀察，不會變更網路。')
        } else if (kind === 'grant') {
          settings = true
          notes.push('文字敘述不會開啟授權；如同意，請自行勾選下方的預先授權。')
        } else if (kind === 'cost' || kind === 'quality' || kind === 'balanced') {
          objectives.add(kind); settings = true; objective = true
        } else if (kind === 'decisions') {
          const count = Number(match[1] ?? match[2])
          if (!Number.isInteger(count) || count < 1 || count > 20) problems.push('決策次數上限須為 1 到 20 的整數。')
          else next.maxDecisions = count
          settings = true
        } else if (kind === 'priority') {
          const word = match[2] ?? match[3]
          const priority = match[1] ? Number(match[1]) : word ? priorityWords[word] : 5
          if (priority < 1 || priority > 5) problems.push('優先級須為 1 到 5（5 最高）。')
          else {
            add({ ids: scope, group, priority })
            if (!match[1] && !word) notes.push('僅說「優先」時，採用最高優先級 5。')
          }
        } else if (kind === 'limit') {
          limiting = true; comparator = undefined
        } else if (kind === 'hard') {
          hard = true
        } else if (kind === 'up' || kind === 'low') {
          if (/不(可|得)/.test(match[0])) hard = true
          const postfix = /^(以上|以下|以內|內)$/.test(match[0])
          if (postfix && current) current.comparator = kind
          else comparator = kind
        } else if (kind === 'rtt' || kind === 'loss' || kind === 'throughput') {
          if (kind === 'throughput' && (match[1] ?? match[2])) notes.push('上傳／下載方向以需求既有的流量設定為準，本功能不會修改流量。')
          if (current && !current.metric) current.metric = kind
          else if (!(current?.metric === kind && current.num === undefined)) current = add({ ids: scope, group, metric: kind })
          lastTarget = current
        } else if (kind === 'value') {
          const num = match[1] ? Number(match[2]) : Number(match[3])
          const unit = match[1] ?? match[4]
          if (!unit && !limiting) problems.push(`「${show(clause)}」的數值缺少單位（例：ms、%、Mbps）。`)
          if (limiting) {
            current ??= lastTarget ?? add({ ids: scope, group })
            if (current.limit !== undefined) problems.push(`「${show(clause)}」有多個最差可接受值。`)
            current.limit = num; current.limitUnit = unit; limiting = false
          } else {
            if (!current || current.num !== undefined) current = add({ ids: scope, group })
            current.num = num; current.unit = unit; scopeUsed = true
            if (current.metric) lastTarget = current
            lastTarget ??= current
          }
          if (comparator) current.comparator = comparator
          comparator = undefined
        }
      })
      for (const preference of own.filter(item => item.priority !== undefined && !item.metric)) {
        const bound = own.filter(item => item.metric && (!preference.ids.length || item.ids.join() === preference.ids.join()))
        if (!bound.length) continue
        for (const target of bound) {
          if (target.priority !== undefined && preference.priority !== target.priority) problems.push('同一項目標有多個優先級。')
          target.priority = preference.priority
        }
        rows.splice(rows.indexOf(preference), 1)
      }
      if (limiting || comparator) problems.push(`「${show(clause)}」缺少數值，請連同數值與單位說明。`)
      if (hard) {
        const bound: Statement[] = own.length ? own : lastTarget ? [lastTarget] : []
        if (bound.length) bound.forEach(row => { row.hard = true })
        else problems.push(`「${show(clause)}」的硬性要求沒有對應的指標值，請寫在同一句。`)
      }
      if (objective && scoped) problems.push('成本／品質取向是整個實驗的設定，無法只套用或排除個別 UE；要區分 UE 請改用優先級（例：UE 編號＋最高優先）。')
    }

    if (excluded.length) {
      if (!rows.length) problems.push('例外只能用在 UE 目標或優先級；整體取向與授權無法排除個別 UE。')
      for (const row of rows) {
        const base = row.ids.length ? row.ids : allIds
        row.ids = base.filter(id => !excluded.includes(id))
        row.group = true
        if (!row.ids.length) problems.push('排除例外後沒有任何 UE，請重新指定。')
      }
      notes.push(`本句排除：${unique(excluded.map(ueName)).join('、')}。`)
    } else if (mentioned && !rows.length && !settings) rows.push({ ids: scope, group })
    fresh.push(...rows)
  }

  if (objectives.size > 1) problems.push('同時指定了多種取向，請擇一；若兩者都重要請說「兼顧成本與品質」。')
  else if (objectives.size) next.objective = [...objectives][0]

  const waiting: Statement[] = []
  const written = new Map<string, { group: boolean; signature: string }>()
  const priorities: Statement[] = []
  const statements = merge(pending, fresh)
  for (const source of statements) {
    const row = { ...source }
    if (!row.ids.length && allIds.length === 1) { row.ids = allIds; notes.push(`僅有一項需求，套用於 ${ueName(allIds[0])}。`) }
    if (row.priority !== undefined && row.ids.length && !row.metric && row.num === undefined && row.limit === undefined) { priorities.push(row); continue }
    if (!row.ids.length || !row.metric || (row.num === undefined && row.limit === undefined)) { waiting.push(row); continue }

    const metric = row.metric, label = metricLabels[metric]
    if (row.comparator && row.comparator !== (metric === 'throughput' ? 'low' : 'up')) {
      problems.push(`${label}的目標只能是「${metric === 'throughput' ? '至少' : '不超過'}」某值，請確認比較方向。`); continue
    }
    if ((row.num !== undefined && !row.unit) || (row.limit !== undefined && !row.limitUnit && !row.unit && row.num !== undefined)) {
      problems.push(`${label}的數值缺少單位（${metric === 'rtt' ? 'ms 或秒' : metric === 'loss' ? '% 或千分之' : 'bps、Kbps、Mbps、Gbps'}）。`); continue
    }
    const threshold = row.num === undefined ? undefined : normalize(metric, row.num, row.unit!)
    const limitUnit = row.limitUnit ?? row.unit
    let limit = row.limit === undefined || !limitUnit ? undefined : normalize(metric, row.limit, limitUnit)
    if ((row.num !== undefined && threshold === undefined) || (row.limit !== undefined && limit === undefined)) {
      problems.push(`${label}的單位缺漏或不相符。`); continue
    }
    if (row.limit !== undefined && !row.limitUnit) notes.push(`${label}的最差可接受值沿用目標值單位 ${row.unit}。`)
    if (row.hard) {
      if (limit !== undefined && limit !== threshold) { problems.push(`${label}同時有硬性要求與不同的最差可接受值，請擇一說明。`); continue }
      if (threshold !== undefined) { limit = threshold; notes.push(`${label}為硬性要求：最差可接受值等於目標值。`) }
    }
    if (threshold !== undefined && !row.comparator) notes.push(`${label}未說明方向，視為${metric === 'throughput' ? '至少' : '不超過'}指定值。`)

    for (const demandId of row.ids) {
      const demand = demands.find(item => item.demandId === demandId)!
      const key = JSON.stringify([demandId, metric])
      const signature = JSON.stringify([threshold, limit, row.priority])
      const before = written.get(key)
      if (before && before.signature !== signature) {
        if (!before.group && row.group) continue
        if (before.group === Boolean(row.group)) { problems.push(`${demand.ueId} 的${label}在本次敘述中有互相衝突的值。`); continue }
        notes.push(`${demand.ueId} 的${label}以個別指定值取代群組設定。`)
      }
      written.set(key, { group: Boolean(row.group), signature })
      const existing = next.targets.find(item => item.demandId === demandId && item.metric === metric)
      if (threshold === undefined) {
        if (!existing) { if (!waiting.includes(row)) waiting.push(row); continue }
        if (limit !== undefined) existing.limit = limit
        if (row.priority !== undefined) existing.priority = row.priority
      } else if (existing) {
        if (!before) notes.push(`更新 ${demand.ueId} 的${label}${limit === undefined && existing.limit !== undefined ? '，保留原有最差可接受值' : ''}。`)
        existing.threshold = threshold
        if (limit !== undefined) existing.limit = limit
        if (row.priority !== undefined) existing.priority = row.priority
      } else {
        next.targets.push({ demandId, metric, threshold, ...(limit === undefined ? {} : { limit }), priority: row.priority ?? 3 })
        if (row.priority === undefined && !statements.some(item => !item.metric && item.priority !== undefined && item.ids.includes(demandId))) notes.push('未指定優先級時採用 3（1 最低、5 最高）。')
      }
      const sendRate = demand.traffic.loadParameters.targetSendRateBps
      if (metric === 'throughput' && threshold !== undefined && sendRate !== undefined && threshold > sendRate)
        notes.push(`${demand.ueId} 的吞吐量目標高於其傳送速率，可能無法達成；本功能不會修改流量。`)
    }
  }
  for (const row of priorities) {
    const without: string[] = []
    for (const demandId of row.ids) {
      const targets = next.targets.filter(item => item.demandId === demandId)
      if (targets.length) targets.forEach(item => { item.priority = row.priority! })
      else without.push(demandId)
    }
    if (without.length) waiting.push({ ...row, ids: without })
  }
  for (const row of next.targets.filter(item => written.has(JSON.stringify([item.demandId, item.metric])))) {
    for (const error of validateGoals({ ...emptyManagementGoals, targets: [row] }, demands)) problems.push(error.replace('第 1 項目標', '目標'))
  }

  if (!recognized) problems.push('沒有找到可設定的目標，請說明 UE、指標與數值。')
  if (problems.length) return { value, pending, notes: [], problems: unique(problems) }
  const open = waiting.filter(row => row.metric || row.num !== undefined || row.limit !== undefined || row.priority !== undefined
    || !row.ids.length || !row.ids.every(id => next.targets.some(item => item.demandId === id)))
  return { value: next, pending: open, notes: unique(notes), problems: [] }
}

export function pendingQuestion(row: Statement, demands: ServiceDemand[]) {
  const who = unique(row.ids.map(id => demands.find(item => item.demandId === id)?.ueId ?? id)).join('、')
  const known = [row.metric && metricLabels[row.metric], row.num !== undefined && `${row.num} ${row.unit ?? ''}`,
    row.limit !== undefined && `最差 ${row.limit} ${row.limitUnit ?? ''}`, row.priority !== undefined && `優先級 ${row.priority}`].filter(Boolean).join('、')
  const missing = [!row.ids.length && '哪個 UE', !row.metric && '哪個指標（延遲、丟包率或吞吐量）',
    row.num === undefined && '目標值與單位'].filter(Boolean).join('、')
  return `${who ? `${who}：` : ''}${known ? `已知 ${known}。` : ''}請補充${missing}。`
}
