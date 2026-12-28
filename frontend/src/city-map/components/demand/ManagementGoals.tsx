import { useEffect, useLayoutEffect, useState } from 'react'
import { serviceName } from '../../../i18n/terms'
import type { ServiceDemand } from '../../../services/intent/cityDemandWorkspace'
import {
  formatGoal, metricLabels, metricUnits, objectiveLabels, pendingQuestion, understandGoals, validateGoals, withoutLegacyRate,
  qosControllers, qosPolicySummary, qosProfiles, qosRateMax, qosTriggers, type QosPolicy,
  type GoalMetric, type GoalObjective, type GoalTarget, type ManagementGoalsValue, type Statement,
} from '../../domain/managementGoals'
import { assistantTextLimit, useExperimentAssistant, type AssistantProposal, type AssistantScope } from '../../../services/intent/experimentAssistant'

const field = 'min-h-9 w-full min-w-0 rounded border px-2'
const button = 'min-h-9 rounded border px-3 disabled:opacity-40'

export function AssistantLog({ assistant }: { assistant: ReturnType<typeof useExperimentAssistant> }) {
  return <div className="space-y-2 break-words">
    <p className="text-slate-600">只有按「詢問 AI」才會把這段問題、近期對話與本次實驗資料交給系統設定的 AI 模型；請勿輸入個人資料。每次最多 {assistantTextLimit} 字，回答僅供參考。</p>
    {assistant.messages.length > 0 && <div role="log" aria-label="AI 對話" className="max-h-60 space-y-1 overflow-auto rounded border p-2">
      {assistant.messages.map((row, i) => <p key={i} className="whitespace-pre-wrap">{row.role === 'user' ? '問' : 'AI'}：{row.text}</p>)}
    </div>}
    {assistant.busy && <p role="status">AI 回覆中… <button type="button" className="underline" onClick={assistant.cancel}>取消</button></p>}
    {assistant.error && <p role="alert" className="text-amber-700">{assistant.error}</p>}
  </div>
}

function proposalChanges(current: ManagementGoalsValue, proposal: AssistantProposal, name: (demandId: string) => string) {
  const find = (rows: GoalTarget[], row: GoalTarget) => rows.find(item => item.demandId === row.demandId && item.metric === row.metric)
  const title = (row: GoalTarget) => `${name(row.demandId)}・${metricLabels[row.metric]}`
  const describe = (row: GoalTarget) => `${metricUnits[row.metric].comparator} ${formatGoal(row.metric, row.threshold)}、${
    row.limit === undefined ? '未同意放寬值' : `最差可接受 ${formatGoal(row.metric, row.limit)}`}、優先級 ${row.priority}`
  return [
    ...proposal.targets.flatMap(row => {
      const old = find(current.targets, row)
      if (!old) return [`新增 ${title(row)}：${describe(row)}`]
      return describe(old) === describe(row) ? [] : [`修改 ${title(row)}：${describe(old)} → ${describe(row)}`]
    }),
    ...current.targets.filter(row => !find(proposal.targets, row)).map(row => `移除 ${title(row)}：${describe(row)}`),
    ...(current.objective === proposal.objective ? [] : [`整體取向：${objectiveLabels[current.objective]} → ${objectiveLabels[proposal.objective]}`]),
  ]
}

export function ManagementGoals({ demands, value: stored, onChange, disabled, onDirty, scope, saved, trafficDirection, pccAvailable }: {
  onDirty: (dirty: boolean) => void
  trafficDirection?: string
  pccAvailable: boolean
  demands: ServiceDemand[]; value: ManagementGoalsValue; onChange: (v: ManagementGoalsValue) => void; disabled?: boolean
  scope?: AssistantScope; saved?: boolean
}) {
  const value = withoutLegacyRate(stored)
  const [draft, setDraft] = useState(value)
  const [input, setInput] = useState('')
  const [pending, setPending] = useState<Statement[]>([])
  const [history, setHistory] = useState<string[]>([])
  const [notes, setNotes] = useState<string[]>([])
  const [problems, setProblems] = useState<string[]>([])
  const committed = JSON.stringify(value)
  const demandKey = JSON.stringify(demands.map(row => [row.demandId, row.ueId]))

  const changed = JSON.stringify(draft) !== committed
  const ready = Boolean(scope && saved && !disabled && !changed && !pending.length)
  const assistant = useExperimentAssistant(scope, ready, demands)

  function clearChat() {
    setInput(''); setPending([]); setHistory([]); setNotes([]); setProblems([]); assistant.reset()
  }
  useEffect(() => { setDraft(value) }, [committed])
  useEffect(clearChat, [demandKey])
  // 本機策略：需求清單一變動，尚未套用的多 UE 保護與啟動前增開同意即撤回（已套用者由 workspace model 清除）。
  useEffect(() => {
    setDraft(current => JSON.stringify(current) === committed ? current
      : current.qosPolicy?.trigger === 'onContention' ? { ...current, qosPolicy: undefined, allowScaling: false, allowReconnect: false, initialUpfSelection: undefined, allowStartupUpf: undefined }
      : current.allowStartupUpf ? { ...current, allowStartupUpf: undefined } : current)
  },[JSON.stringify(demands)])
  // 本機策略：PCC 不可用時，併用同意整組撤回，不留下只剩啟動前增開或只剩保護的授權。
  useEffect(() => {
    if (!pccAvailable && !disabled) setDraft(current => current.allowStartupUpf && current.qosPolicy
      ? { ...current, qosPolicy: undefined, initialUpfSelection: undefined, allowStartupUpf: undefined } : current)
  }, [pccAvailable, disabled])

  const bidirectional = trafficDirection === 'bidirectional'
  const errors = validateGoals(draft, demands, bidirectional)
  const policy = draft.qosPolicy
  const contention = policy?.trigger === 'onContention'
  const unchanging = !draft.allowScaling && !draft.allowReconnect
  const policyAllowed = demands.length === 1 && unchanging && !draft.initialUpfSelection
  const contentionAllowed = demands.length >= 2 && unchanging && !draft.initialUpfSelection
  // 本機策略：政策任何變更都撤回第二上限同意，除非本次就是在填寫它。
  const combined = contention && draft.allowStartupUpf === true
  const setPolicy = (patch: Partial<QosPolicy>) => setDraft({ ...draft,
    // 本機策略：換控制方式即撤回併用同意，須重新勾選。
    ...('controller' in patch && { initialUpfSelection: undefined, allowStartupUpf: undefined }),
    allowScaling: Boolean(patch.allowPathTrial), allowReconnect: Boolean(patch.allowPathTrial),
    qosPolicy: { ...policy!, retryMaxKbps: undefined, allowDirectRetryCap: undefined, allowPathTrial: undefined, ...patch } })
  const withoutRetry = (goals: ManagementGoalsValue) => goals.maxDecisions === draft.maxDecisions || !goals.qosPolicy
    ? goals : { ...goals, allowScaling: false, allowReconnect: false,
      qosPolicy: { ...goals.qosPolicy, retryMaxKbps: undefined, allowDirectRetryCap: undefined, allowPathTrial: undefined } }
  // 換設定檔即撤回 GBR 同意，須重新勾選（本機策略）。
  const pickProfile = (profile: QosPolicy['profile']) => setPolicy({ profile, allowGbr: false, gbrKbps: undefined, agentAlternative: undefined })
  const legs = ([['ul', '上行'], ['dl', '下行']] as const).filter(([leg]) => contention || bidirectional || trafficDirection === leg.toUpperCase())
  const rateInputs = (key: 'maxKbps' | 'gbrKbps' | 'retryMaxKbps', title: string) => <div className="grid grid-cols-2 gap-2">
    {legs.map(([direction, text]) => <label key={direction}>{text}{title}（kbps）
      <input className={field} type="number" min={1} max={qosRateMax[key === 'gbrKbps' ? key : 'maxKbps']} step={1}
        value={Number.isFinite(policy![key]![direction]) ? policy![key]![direction] : ''}
        onChange={event => {
          const rate = event.target.valueAsNumber
          // The saved rate pair has a fixed shape. Only active legs are sent to the PCF.
          setPolicy({ [key]: contention || bidirectional ?{ ...policy![key]!, [direction]: rate } : { ul: rate, dl: rate } })
        }} /></label>)}
  </div>
  const offeredKbps = (demands[0]?.traffic.loadParameters.targetSendRateBps ?? 0) / 1000
  const editing = changed || Boolean(input.trim() || pending.length || problems.length)
  useLayoutEffect(() => onDirty(editing), [editing, onDirty])
  const label = (demand: ServiceDemand, i: number) => `${demand.ueId}・${serviceName(demand.serviceId, i)}`

  function send() {
    const turn = understandGoals(input, demands, draft, pending)
    setProblems(turn.problems)
    if (turn.problems.length) return
    setDraft(withoutRetry(turn.value))
    setPending(turn.pending)
    setNotes(turn.notes)
    setHistory(rows => [...rows, input.trim()])
    setInput('')
  }

  async function askAssistant() {
    const text = input
    if (!await assistant.send(text)) return
    setInput(current => current === text ? '' : current)
    setProblems([])
  }
  const proposed = assistant.proposal
  const differences = proposed ? proposalChanges(value, proposed, id => {
    const at = demands.findIndex(row => row.demandId === id)
    return at < 0 ? '需求已移除' : label(demands[at], at)
  }) : []

  function previewProposal() {
    if (!ready || !proposed) return
    const next = { ...value, ...proposed }
    if (validateGoals(next, demands, bidirectional).length) return
    setDraft(next)
    setNotes([])
    setProblems([])
  }

  const edit = (index: number, patch: Partial<GoalTarget>) =>
    setDraft({ ...draft, targets: draft.targets.map((row, i) => i === index ? { ...row, ...patch } : row) })

  const free = demands.flatMap(demand => (Object.keys(metricLabels) as GoalMetric[]).map(metric => ({ demandId: demand.demandId, metric })))
    .find(slot => !draft.targets.some(row => row.demandId === slot.demandId && row.metric === slot.metric))

  const amount = (metric: GoalMetric, n: number | undefined) =>
    n === undefined || !Number.isFinite(n) ? '' : Number((n / metricUnits[metric].scale).toFixed(6))

  return <section data-testid="management-goals" aria-label="管理目標理解" className="min-w-0 space-y-2 rounded border p-3 text-xs">
    <h4 className="font-bold">實驗前的管理目標</h4>
    <fieldset disabled={disabled} className="min-w-0 space-y-2">
      <label className="block space-y-1">
        <span>用文字描述各 UE 的目標，可分多次補充（不會修改流量）</span>
        <textarea className="w-full rounded border p-2" rows={3} maxLength={2000} value={input}
          placeholder={`${demands[0]?.ueId ?? 'UE 編號'} 延遲低於 50ms，最差 80ms，丟包 1% 以下；成本優先`}
          onChange={event => setInput(event.target.value)} />
      </label>
      <div className="flex flex-wrap gap-2">
        <button type="button" disabled={!input.trim() || !demands.length} onClick={send} className={button}>本機解析</button>
        {scope && <button type="button" disabled={!ready || assistant.busy || !input.trim() || input.trim().length > assistantTextLimit}
          onClick={() => void askAssistant()} className={button}>詢問 AI</button>}
        <button type="button" onClick={clearChat} className={button}>清除對話</button>
      </div>
      {!scope && !disabled && <p className="text-slate-600">保存目前設定後，可選擇詢問 AI。</p>}
      {scope && <>
        {input.trim().length > assistantTextLimit && <p role="status" className="text-amber-700">詢問 AI 最多 {assistantTextLimit} 字，目前 {input.trim().length} 字。</p>}
        {!ready && !disabled && <p className="text-slate-600">詢問 AI 前，請先保存設定、套用或還原表單變更，並回答待補充的問題。</p>}
        <AssistantLog assistant={assistant} />
        {proposed && <div className="space-y-1 rounded border p-2 break-words">
          <p className="font-semibold">AI 建議的差異（尚未採用）</p>
          {differences.length ? <ul className="list-disc pl-4">{differences.map(row => <li key={row}>{row}</li>)}</ul> : <p>與目前目標相同。</p>}
          <p className="text-slate-600">預先授權與決策次數上限維持您的設定。</p>
          {differences.length > 0 && <button type="button" disabled={!ready} onClick={previewProposal} className={button}>帶入表單預覽</button>}
        </div>}
      </>}
      {!demands.length && <p role="status">請先新增服務需求，才能設定目標。</p>}
      {history.length > 0 && <ol aria-label="已理解的敘述" className="list-decimal break-words pl-4 text-slate-600">{history.map((row, i) => <li key={i}>{row}</li>)}</ol>}
      {problems.length > 0 && <div role="alert" className="break-words text-amber-700">
        <p className="font-bold">這次的敘述尚未採用，請修改後重新送出：</p>
        <ul className="list-disc pl-4">{problems.map(row => <li key={row}>{row}</li>)}</ul>
      </div>}
      {pending.length > 0 && <div role="status" className="text-amber-700">
        <p className="font-bold">還需要您回答：</p>
        <ul className="list-disc pl-4">{pending.map((row, i) => <li key={i}>{pendingQuestion(row, demands)}
          <button type="button" className="ml-1 underline" onClick={() => setPending(rows => rows.filter((_, j) => j !== i))}>不需要這項</button></li>)}</ul>
      </div>}

      <div className="space-y-2">
        <p className="font-semibold">管理目標 · {draft.targets.length} 項</p>
        {draft.targets.map((row, i) => <details key={i} className="rounded border p-2" open={i >= value.targets.length || undefined}>
          <summary className="cursor-pointer break-words py-1">
            {demands.find(d => d.demandId === row.demandId)?.ueId ?? '需求已移除'} · {metricLabels[row.metric]} {metricUnits[row.metric].comparator} {Number.isFinite(row.threshold) ? formatGoal(row.metric, row.threshold) : '未填'} · 優先級 {row.priority}
          </summary>
          <div role="group" aria-label={`第 ${i + 1} 項目標`} className="mt-2 grid grid-cols-2 gap-2">
          <label className="col-span-2">需求<select className={field} value={row.demandId} onChange={event => edit(i, { demandId: event.target.value })}>
            {!demands.some(d => d.demandId === row.demandId) && <option value={row.demandId}>需求已移除</option>}
            {demands.map((d, j) => <option key={d.demandId} value={d.demandId}>{label(d, j)}</option>)}
          </select></label>
          <label>指標<select className={field} value={row.metric}
            onChange={event => edit(i, { metric: event.target.value as GoalMetric, threshold: NaN, limit: undefined })}>
            {Object.entries(metricLabels).map(([key, text]) => <option key={key} value={key}>{text}</option>)}
          </select></label>
          <label>優先級（5 最高）<select className={field} value={row.priority} onChange={event => edit(i, { priority: Number(event.target.value) })}>
            {[5, 4, 3, 2, 1].map(n => <option key={n} value={n}>{n}</option>)}
          </select></label>
          <label>目標 {metricUnits[row.metric].comparator}（{metricUnits[row.metric].unit}）
            <input className={field} type="number" min={0} step="any" value={amount(row.metric, row.threshold)}
              onChange={event => edit(i, { threshold: event.target.value === '' ? NaN : Number(event.target.value) * metricUnits[row.metric].scale })} /></label>
          <label>最差可接受（選填）
            <input className={field} type="number" min={0} step="any" value={amount(row.metric, row.limit)}
              onChange={event => edit(i, { limit: event.target.value === '' ? undefined : Number(event.target.value) * metricUnits[row.metric].scale })} /></label>
          <button type="button" className={`${button} col-span-2`} onClick={() => setDraft({ ...draft, targets: draft.targets.filter((_, j) => j !== i) })}>刪除此目標</button>
          </div>
        </details>)}
        <button type="button" disabled={!free} className={button}
          onClick={() => free && setDraft({ ...draft, targets: [...draft.targets, { ...free, threshold: NaN, priority: 3 }] })}>新增目標</button>
      </div>

      <label className="block">整體取向<select className={field} value={draft.objective}
        onChange={event => setDraft({ ...draft, objective: event.target.value as GoalObjective })}>
        {Object.entries(objectiveLabels).map(([key, text]) => <option key={key} value={key}>{text}</option>)}
      </select></label>
      <label className="block">決策次數上限（1–20）<input className={field} type="number" min={1} max={20} step={1}
        value={Number.isFinite(draft.maxDecisions) ? draft.maxDecisions : ''}
        onChange={event => setDraft(withoutRetry({ ...draft, maxDecisions: event.target.value === '' ? NaN : Number(event.target.value) }))} /></label>
      <fieldset className="space-y-1">
        <legend className="font-semibold">預先授權（預設皆不允許）</legend>
        <label className="block">新 PDU Session 的 UPF 選擇
          <select className={field} disabled={draft.allowScaling || Boolean(policy)}
            value={draft.initialUpfSelection ?? ''}
            onChange={event => setDraft({ ...draft, allowStartupUpf: undefined, initialUpfSelection: (event.target.value || undefined) as ManagementGoalsValue['initialUpfSelection'] })}>
            <option value="">{draft.allowScaling && !policy ? '隨擴充授權按連線數分配' : '沿用預設路徑'}</option>
            <option value="fixed">固定規則 · 優先選連線數較少的 UPF</option>
            <option value="agent">AI · 依現有連線與需求選擇分配方式</option>
          </select>
        </label>
        {draft.initialUpfSelection && !policy && <>
          <p className="text-slate-600">只在啟動時選擇一次策略，僅分配新連線。保留既有連線，{draft.allowStartupUpf ? '' : '不調整副本，'}不調整 QoS 政策。</p>
          {/* TS 23.501 §6.3.3: 建立 PDU Session 時選擇 UPF。增開條件、次數與清理方式是本機策略。 */}
          <label className="flex gap-2"><input type="checkbox" checked={draft.allowStartupUpf === true}
            onChange={event => setDraft({ ...draft, allowStartupUpf: event.target.checked ? true : undefined })} />允許啟動前增開一台 UPF（含清理時重新註冊其上的 UE）</label>
          <p className="text-slate-600">僅在只有一條可用的作用中 UPF 路徑且沒有任何既有連線時，於建立連線前將備援中央 UPF 由 0 增為 1，只做一次。固定規則：備援可用即增開，並按連線數分配。AI：依量測到的出口上限與預計流量決定增開或維持。不會移動既有連線。</p>
          <p className="text-slate-600">同意後，實驗清理釋放新增的 UPF 時，只會讓分配到該 UPF 的 UE 重新註冊，這些連線會中斷。這不是執行中的擴充或重新連線授權。</p>
        </>}
        {!policy?.allowPathTrial && <>
        <label className="flex gap-2"><input type="checkbox" checked={draft.allowScaling} disabled={Boolean(draft.initialUpfSelection) || Boolean(policy) && !draft.allowScaling}
          onChange={event => setDraft({ ...draft, allowScaling: event.target.checked, allowReconnect: event.target.checked && draft.allowReconnect })} />允許自動增減 NF 副本</label>
        <label className="flex gap-2"><input type="checkbox" checked={draft.allowReconnect} disabled={!draft.allowScaling}
          onChange={event => setDraft({ ...draft, allowReconnect: event.target.checked })} />擴充 UPF 時允許重新連線</label>
        </>}
        <p className="text-slate-600">未授權任何操作時，只觀測網路。即使允許重新連線，代理仍會保護標示「必須保持連線」的需求。</p>
      </fieldset>
      {/* TS 29.514 §4.2.2: AF 提出請求；TS 23.503 §6.1.3: 由 PCF 決定政策。主動授權、單次嘗試與觸發條件是本機策略。 */}
      <fieldset className="space-y-1">
        <legend className="font-semibold">PCF 動態 QoS 政策（預設不授權）</legend>
        <label className="flex gap-2"><input type="checkbox" checked={Boolean(policy) && !contention} disabled={contention || !policy && (!policyAllowed || !pccAvailable)}
          onChange={event => setDraft({ ...draft, qosPolicy: event.target.checked
            ? { profile: 'data', maxKbps: { ul: NaN, dl: NaN }, allowGbr: false, trigger: 'afterBaseline' } : undefined })} />授權一次 PCF QoS 政策嘗試</label>
        <p className="text-slate-600">上方的目標是您在本機的需求，本身不會變更網路。勾選後，系統才可向 PCF 提出一次政策請求，由 PCF 決定是否授權。限單一需求，不可與自動擴充或重新連線並用。PCF 接受不代表已生效，也不保證吞吐量；清理時要求撤銷。</p>
        {/* 依部署是否開通動態 PCC（N5，TS 29.514 §4.2）停用新授權是本機策略；後端啟動前仍會拒絕。 */}
        {!pccAvailable && <p role="status" className="text-amber-700">本部署未開通動態 PCC（或無法確認），無法新增授權。{policy ? '請取消勾選並套用，否則啟動會被拒絕。' : ''}</p>}
        {/* TS 23.503 §6.3.1: PCF 的 PCC rule 限速。另行同意、觸發條件與控制方式是本機策略。 */}
        <label className="flex gap-2"><input type="checkbox" checked={contention} disabled={!contention && (Boolean(policy) || !contentionAllowed || !pccAvailable)}
          onChange={event => setDraft({ ...draft, allowScaling: false, allowReconnect: false, ...(contention && { initialUpfSelection: undefined, allowStartupUpf: undefined }), qosPolicy: event.target.checked
            ? { profile: 'data', maxKbps: { ul: NaN, dl: NaN }, allowGbr: false, trigger: 'onContention', targetDemandId: '', protectedDemandId: '', controller: 'fixed' } : undefined })} />授權多 UE 保護：限制一項背景需求，保護另一項需求</label>
        <p className="text-slate-600">自動擴充的授權不包含此項。限兩項以上需求。只限制您選的背景需求，不改動發送流量與目標。兩者須屬不同 UE 且共用路徑，啟動後另行檢查。</p>
        {contention && <>
          {([['targetDemandId', '要限制的背景需求', 'protectedDemandId'], ['protectedDemandId', '要保護的需求', 'targetDemandId']] as const).map(([key, text, other]) =>
            <label key={key} className="block">{text}<select className={field} value={policy![key]} onChange={event => setPolicy({ [key]: event.target.value })}>
              <option value="">請選擇</option>
              {demands.map((d, i) => <option key={d.demandId} value={d.demandId} disabled={d.demandId === policy![other]}>{label(d, i)}</option>)}
            </select></label>)}
          <label className="block">控制方式<select className={field} value={policy!.controller} onChange={event => setPolicy({ controller: event.target.value as QosPolicy['controller'] })}>
            {Object.entries(qosControllers).map(([key, text]) => <option key={key} value={key}>
              {key === 'agent' && policy!.allowDirectRetryCap ? '模型決定：可選第一上限，或在證據符合時直接選第二上限（已另行同意），或維持不變' : text}</option>)}
          </select></label>
          {/* TS 23.501 §6.3.3、TS 23.503 §6.3.1: 併用的條件與順序是本機策略。 */}
          <label className="flex gap-2"><input type="checkbox" checked={combined}
            disabled={!combined && (!pccAvailable || Boolean(policy!.allowPathTrial) || !(draft.maxDecisions >= (policy!.retryMaxKbps ? 3 : 2)))}
            onChange={event => setDraft({ ...draft, initialUpfSelection: event.target.checked ? policy!.controller : undefined, allowStartupUpf: event.target.checked ? true : undefined })} />先分配新連線，仍有爭用再保護（含啟動前增開一台 UPF）</label>
          <p className="text-slate-600">選填，預設關閉。勾選即同時同意：用上面相同的控制方式分配新連線，並可在建立任何連線前，將備援中央 UPF 由 0 增為 1（只做一次）。清理時若釋放它，分配到該 UPF 的 UE 會重新註冊，連線中斷。這不是執行中的擴充、搬移或重新連線授權，不可與試用其他 UPF 併用。決策次數上限至少 2；另用第二上限時至少 3。</p>
          {rateInputs('maxKbps', '背景最大速率')}
          {policy!.controller === 'agent' && <>
            {/* TS 29.514 §4.2.3: 更新既有 AF 工作階段；§4.2.4: 刪除。觸發條件與僅一次是本機策略。 */}
            <label className="flex gap-2"><input type="checkbox" checked={Boolean(policy!.retryMaxKbps)}
              disabled={Boolean(policy!.allowPathTrial) || (!policy!.retryMaxKbps && !(draft.maxDecisions >= (combined ? 3 : 2)))}
              onChange={event => setPolicy({ retryMaxKbps: event.target.checked ? { ul: NaN, dl: NaN } : undefined })} />另行同意第二個更低的上限（決策次數上限須至少 2）</label>
            <p className="text-slate-600">只有在第一次調整確認生效後，受保護需求仍持續未達標時，模型才可在同一個工作階段改用一次您填的第二個上限（數值不可更改，也可以不用）。結束時撤銷。上行與下行都須低於第一個上限。</p>
            {policy!.retryMaxKbps && rateInputs('retryMaxKbps', '第二上限')}
            {/* 本機策略：證據門檻由後端判定；勾選只是同意，不保證模型採用。 */}
            {policy!.retryMaxKbps && <label className="flex gap-2"><input type="checkbox" checked={policy!.allowDirectRetryCap === true}
              onChange={event => setPolicy({ retryMaxKbps: policy!.retryMaxKbps, allowDirectRetryCap: event.target.checked ? true : undefined })} />允許 AI 直接選第二上限（僅限單向背景且量測顯示第一上限放不下時；不保證改善服務）</label>}
            <label className="flex gap-2"><input type="checkbox" checked={Boolean(policy!.allowPathTrial)}
              disabled={combined || Boolean(policy!.retryMaxKbps) || !(draft.maxDecisions >= 2)}
              onChange={event => setPolicy({ allowPathTrial: event.target.checked ? true : undefined })} />另行允許試用其他 UPF（一次）</label>
            <p className="text-slate-600">若限速未能恢復服務，撤銷並驗證後仍連續三個窗口未達標，AI 可新增一個 UPF，讓受保護的 UE 重新註冊。該 UE 的所有連線會暫停，IP 可能改變。回復時可能再次中斷。需要至少兩次決策，與第二上限擇一。</p>
          </>}
          {policy!.protectedDemandId && !draft.targets.some(row => row.demandId === policy!.protectedDemandId) &&
            <p role="status" className="text-amber-700">受保護需求尚未設定目標，請在上方新增，才能明確判斷是否未達標。</p>}
        </>}
        {policy && !contention && <>
          <label className="block">QoS 設定檔<select className={field} value={policy.profile} onChange={event => pickProfile(event.target.value as QosPolicy['profile'])}>
            {Object.entries(qosProfiles).map(([key, row]) => <option key={key} value={key} disabled={!bidirectional && (row.gbr || key === 'session')}>
              {row.label}（{key === 'session' ? '不建立專屬 Flow' : `5QI ${row.fiveQi}`}{row.gbr ? '・GBR' : ''}）</option>)}
          </select></label>
          {/* TS 29.514 §4.2.2: AF 提出請求；TS 23.503 §6.3.1: PCF 決定 PCC rule。模型僅擇一與單次嘗試是本機策略。 */}
          <label className="block">AI 備選政策<select className={field} value={policy.agentAlternative ?? ''}
            disabled={!policyAllowed || !pccAvailable || policy.profile === 'session'}
            onChange={event => setPolicy({ agentAlternative: (event.target.value || undefined) as QosPolicy['agentAlternative'] })}>
            <option value="">關閉（預設，不使用模型）</option>
            {policy.profile !== 'session' && (['data', 'interactive'] as const).filter(key => key !== policy.profile)
              .map(key => <option key={key} value={key}>{qosProfiles[key].label}（5QI {qosProfiles[key].fiveQi}・非 GBR）</option>)}
          </select></label>
          <p className="text-slate-600">選擇備選即同意 AI 在主要設定檔與備選之間擇一作為向 PCF 的請求候選，或維持不變；只決定一次、最多嘗試一次，仍依套用時機。備選不含 GBR，沿用同一組最大速率數值。是否授權由 PCF 決定，5QI 不保證延遲。</p>
          {!bidirectional && <p className="text-slate-600">GBR 設定檔與 Session-AMBR 需要雙向流量。單向流量只會要求實際傳輸方向的速率。</p>}
          <label className="block">套用時機<select className={field} value={policy.trigger} onChange={event => setPolicy({ trigger: event.target.value as QosPolicy['trigger'] })}>
            {Object.entries(qosTriggers).filter(([key]) => key !== 'onContention').map(([key, text]) => <option key={key} value={key}>{text}</option>)}
          </select></label>
          {rateInputs('maxKbps', policy.profile === 'session' ? ' Session-AMBR' : '最大速率')}
          {qosProfiles[policy.profile].gbr && <>
            {/* TS 23.501 §5.7.2.5: GFBR/MFBR。另行同意是本機策略。 */}
            <label className="flex gap-2"><input type="checkbox" checked={policy.allowGbr}
              onChange={event => setPolicy({ allowGbr: event.target.checked, gbrKbps: event.target.checked ? { ul: NaN, dl: NaN } : undefined })} />另行同意要求保證位元速率（GBR）</label>
            {policy.gbrKbps && rateInputs('gbrKbps', '保證速率')}
            <p className="text-slate-600">模擬 RAN 不預留 GBR 資源，授權值不是實際速率保證。</p>
          </>}
        </>}
      </fieldset>

      {policy && !contention && Object.values(policy.maxKbps).some(rate => rate < offeredKbps) &&
        <p role="status" className="text-amber-700">至少一個方向的上限低於設定的發送速率（{offeredKbps} kbps）。該方向可能丟包，RTT 探測也可能逾時。</p>}
      {(changed || notes.length > 0) && <div className="space-y-1 rounded border p-2 break-words">
        <p className="font-semibold">預覽（套用前不會生效）</p>
        {draft.targets.length === 0 && <p>尚未設定任何 UE 目標。</p>}
        <ul className="list-disc pl-4">{draft.targets.map((row, i) => {
          const at = demands.findIndex(d => d.demandId === row.demandId)
          return <li key={i}>{at < 0 ? '需求已移除' : label(demands[at], at)}：{metricLabels[row.metric]} {metricUnits[row.metric].comparator} {Number.isFinite(row.threshold) ? formatGoal(row.metric, row.threshold) : '未填'}
            ；{row.limit === undefined ? '未同意放寬值' : `最差可接受 ${formatGoal(row.metric, row.limit)}`}；優先級 {row.priority}</li>
        })}</ul>
        <p>{objectiveLabels[draft.objective]}；最多 {Number.isFinite(draft.maxDecisions) ? draft.maxDecisions : '未填'} 次決策；
          {policy ? `${combined ? `先${draft.initialUpfSelection === 'agent' ? '由 AI 選擇新連線分配策略' : '按連線數分配新的連線'}，允許啟動前增開一台 UPF（清理時重新註冊其上的 UE，連線中斷）；之後執行中` : ''}${policy.allowPathTrial ? '' : '不擴充、不重新連線，'}授權向 PCF 請求「${qosPolicySummary(policy, trafficDirection, demands)}」`
            : draft.initialUpfSelection ? `${draft.initialUpfSelection === 'agent' ? 'AI 選擇新連線分配策略' : '按連線數分配新的連線'}${draft.allowStartupUpf ? '；允許啟動前增開一台 UPF，清理時重新註冊其上的 UE（連線中斷）' : ''}` :!draft.allowScaling ? '僅讀取觀察' : draft.allowReconnect ? '可增減副本，並可重新連線（嚴格連線保持者除外）' : '可增減副本，不重新連線'}</p>
        {notes.length > 0 && <><p className="font-semibold">採用的假設</p>
          <ul className="list-disc pl-4">{notes.map(row => <li key={row}>{row}</li>)}</ul></>}
      </div>}
      {errors.length > 0 && <ul role="alert" className="list-disc pl-4 text-red-700">{errors.map(row => <li key={row}>{row}</li>)}</ul>}
      {changed && <p role="status" className="text-amber-700">有尚未套用的變更。</p>}
      <div className="flex flex-wrap gap-2">
        <button type="button" disabled={!changed || Boolean(input.trim()) || errors.length > 0 || pending.length > 0 || problems.length > 0}
          onClick={() => { onChange(draft); setNotes([]) }} className="min-h-9 rounded bg-primary-600 px-4 font-semibold text-white disabled:opacity-40">套用管理目標</button>
        <button type="button" disabled={!editing} onClick={() => { setDraft(value); clearChat() }} className={button}>還原</button>
      </div>
    </fieldset>
  </section>
}
