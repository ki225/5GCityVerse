import { useEffect, useId, useState } from 'react'
import type { DemandLimits } from '../../../domain/scenarioLimits'
import { trafficName } from '../../../i18n/terms'
import type { ServiceDemand } from '../../../services/intent/cityDemandWorkspace'
import {
  formatGoal, metricLabels, metricUnits, objectiveLabels, qosPolicySummary, validateGoals, withoutLegacyRate,
  type GoalTarget, type ManagementGoalsValue,
} from '../../domain/managementGoals'
import { assistantTextLimit, useExperimentAssistant, type AssistantProposal, type AssistantScope } from '../../../services/intent/experimentAssistant'

// 說明浮在最近的 relative 容器下方，圖示不位移。用 span 使唯讀（fieldset disabled）時仍可聚焦。
function Info({ text }: { text: string }) {
  const id = useId()
  return <span className="block h-6 w-6 shrink-0">
    <span role="img" tabIndex={0} aria-label="說明" aria-describedby={id} className="peer inline-flex h-6 w-6 cursor-help items-center justify-center text-base">ⓘ</span>
    <span id={id} role="tooltip" className="absolute inset-x-0 top-full z-10 hidden break-words rounded border bg-white p-2 text-slate-600 shadow hover:block peer-hover:block peer-focus:block">{text}</span>
  </span>
}

export function AssistantLog({ assistant, compact }: { assistant: ReturnType<typeof useExperimentAssistant>; compact?: boolean }) {
  const log = assistant.messages.length > 0 && <div role="log" aria-label="AI 對話" className="max-h-60 space-y-1 overflow-auto rounded border p-2">
    {assistant.messages.map((row, i) => <p key={i} className="whitespace-pre-wrap">{row.role === 'user' ? '問' : 'AI'}：{row.text}</p>)}
  </div>
  return <div className="space-y-2 break-words">
    {!compact && <p className="text-slate-600">只有按「詢問 AI」才會把這段問題、近期對話與本次實驗資料交給系統設定的 AI 模型；請勿輸入個人資料。每次最多 {assistantTextLimit} 字，回答僅供參考。</p>}
    {compact && log && assistant.proposal
      ? <details><summary className="cursor-pointer py-1">查看 AI 問答</summary>{log}</details> : log}
    {assistant.busy && <p role="status">AI 回覆中… <button type="button" className="underline" onClick={assistant.cancel}>取消</button></p>}
    {assistant.error && <p role="alert" className="text-amber-700">{assistant.error}</p>}
  </div>
}

function proposalChanges(current: ManagementGoalsValue, proposal: AssistantProposal, name: (demandId: string) => string) {
  const find = (rows: GoalTarget[], row: GoalTarget) => rows.find(item => item.demandId === row.demandId && item.metric === row.metric)
  const line = (row: GoalTarget) => `${name(row.demandId)}　${goalText(row)}`
  return [
    ...proposal.targets.flatMap(row => {
      const old = find(current.targets, row)
      if (old && goalText(old) === goalText(row) && old.limit === row.limit) return []
      return [{ text: line(row), note: old ? `原：${goalText(old)}・${relaxText(old)}` : '新增', risk: relaxText(row) }]
    }),
    ...current.targets.filter(row => !find(proposal.targets, row)).map(row => ({ text: `移除 ${line(row)}`, note: '', risk: '' })),
    ...(current.objective === proposal.objective ? []
      : [{ text: `取向：${objectiveLabels[current.objective]} → ${objectiveLabels[proposal.objective]}`, note: '', risk: '' }]),
  ]
}

const goalText = (row: GoalTarget) => `${metricLabels[row.metric]} ${metricUnits[row.metric].comparator}${
  Number.isFinite(row.threshold) ? formatGoal(row.metric, row.threshold) : '未填'} · 優先 ${row.priority}`
const relaxText = (row: GoalTarget) => row.limit === undefined || !Number.isFinite(row.limit)
  ? '不放寬' : `可放寬至 ${formatGoal(row.metric, row.limit)}`

// A new proposal never inherits a previous deployment's permissions.
const noAuthorization = {
  allowScaling: false, allowReconnect: false, qosPolicy: undefined, initialUpfSelection: undefined, allowStartupUpf: undefined,
}

export const hasAuthorization = (value: ManagementGoalsValue) => Boolean(value.qosPolicy || value.initialUpfSelection
  || value.allowStartupUpf || value.allowScaling || value.allowReconnect)

export function ManagementGoals({ demands, value: stored, onChange, disabled, scope, saved, trafficDirection, pccAvailable, onDirty, limits, automatic }: {
  limits?: DemandLimits
  automatic?: boolean
  onDirty?: (dirty: boolean) => void
  trafficDirection?: string
  pccAvailable: boolean
  demands: ServiceDemand[]; value: ManagementGoalsValue; onChange: (v: ManagementGoalsValue) => void; disabled?: boolean
  scope?: AssistantScope; saved?: boolean
}) {
  const value = withoutLegacyRate(stored)
  const [input, setInput] = useState('')
  const demandKey = JSON.stringify(demands.map(row => [row.demandId, row.ueId]))
  const ready = Boolean(scope && saved && !disabled)
  const assistant = useExperimentAssistant(scope, ready, demands)

  function clearChat() {
    setInput(''); assistant.reset()
  }
  // 需求改變只作廢對話與建議；未送出的文字保留給使用者。
  useEffect(() => assistant.reset(), [demandKey])

  const bidirectional = trafficDirection === 'bidirectional'
  const errors = validateGoals(value, demands, bidirectional)
  const policy = value.qosPolicy
  const authorized = !automatic && hasAuthorization(value)
  const offeredKbps = (demands[0]?.traffic.loadParameters.targetSendRateBps ?? 0) / 1000
  const label = (demand: ServiceDemand, i: number) => `${trafficName('', '', i, demand.traffic.profileId)} · ${demand.ueId}`

  async function askAssistant() {
    const text = input
    if (!await assistant.send(text)) return
    setInput(current => current === text ? '' : current)
  }
  const proposed = assistant.proposal
  const demandName = (id: string) => {
    const at = demands.findIndex(row => row.demandId === id)
    return at < 0 ? '需求已移除' : label(demands[at], at)
  }
  const differences = proposed ? proposalChanges(value, proposed, demandName) : []
  const next: ManagementGoalsValue | null = proposed && { ...value, targets: proposed.targets, objective: proposed.objective, ...noAuthorization }
  const cap = limits?.automaticPccKbps, mode = limits?.automaticOperations
  let operation = ''
  if (next?.targets.length && proposed) {
    if (cap && proposed.protection) {
      const { protectedDemandId, backgroundDemandId } = proposed.protection
      next.qosPolicy = { profile: 'data', trigger: 'onContention', controller: 'agent', allowGbr: false,
        protectedDemandId, targetDemandId: backgroundDemandId, maxKbps: { ul: cap, dl: cap } }
      operation = `保護 ${demandName(protectedDemandId)} · 競爭時可限制 ${demandName(backgroundDemandId)} 至 ${cap} kbps`
    } else if (mode === 'scaling' || mode === 'scaling-with-reconnect') {
      next.allowScaling = true
      next.allowReconnect = mode === 'scaling-with-reconnect'
      operation = next.allowReconnect ? 'AI 可調整資源與重新連線，可能短暫中斷並變更 IP' : 'AI 可調整網路資源'
    }
  }
  // 套用會清空輸入框，所以有新文字時不可套用舊提案。
  const applicable = Boolean(ready && !input.trim() && next && !validateGoals(next, demands, bidirectional).length)
  // 尚不能詢問時，保留的文字不擋保存，否則無法保存回來。
  const changed = Boolean(differences.length || operation)
  const pending = Boolean((ready && input.trim()) || assistant.busy || changed)
  useEffect(() => {
    onDirty?.(pending)
    return () => onDirty?.(false)
  }, [pending, onDirty])

  const changes = <ul className="space-y-1">{differences.map(row => <li key={row.text}>{row.text}
    {row.risk && <span className="text-amber-700">・{row.risk}</span>}
    {row.note && <span className="block text-slate-600">{row.note}</span>}</li>)}</ul>
  const currentTargets = <ul>{value.targets.map((row, i) => <li key={i}>{demandName(row.demandId)}　{goalText(row)}・{relaxText(row)}</li>)}</ul>

  // 只寫入本機目標；保存與啟動仍由使用者操作。
  function applyProposal() {
    if (!applicable) return
    onChange(next!)
    clearChat()
  }

  const permissions = [
    policy && `PCF QoS 政策：${qosPolicySummary(policy, trafficDirection, demands)}`,
    value.initialUpfSelection && `新連線 UPF：${value.initialUpfSelection === 'agent' ? 'AI 選擇分配方式' : '按連線數分配'}`,
    value.allowStartupUpf && '啟動前增開一台 UPF（清理時重新註冊其上的 UE，連線中斷）',
    value.allowScaling && '自動增減 NF 副本',
    value.allowReconnect && '重新連線（連線會中斷，IP 可能改變）',
    policy?.allowPathTrial && '試用其他 UPF（受保護 UE 的連線會中斷）',
  ].filter(Boolean)

  return <section data-testid="management-goals" aria-label="管理目標理解" className="min-w-0 space-y-2 rounded-lg border border-primary-200 bg-primary-50 p-3 text-xs">
    <div className="relative flex flex-wrap items-center gap-1">
      <h4 className="font-bold">事件與目標</h4>
      <Info text={`按「詢問 AI」才會把問題、近期對話與實驗資料送給 AI 模型；勿輸入個人資料。上限 ${assistantTextLimit} 字，回答僅供參考。`} />
    </div>
    <fieldset disabled={disabled} className="min-w-0 space-y-2">
      <label className="block">
        <span className="sr-only">事件或服務目標</span>
        <textarea className="w-full rounded border bg-white p-2" rows={3} maxLength={2000} value={input} disabled={!ready}
          placeholder="例：現場發生緊急事件，請優先保障救援通訊的低延遲。"
          onChange={event => setInput(event.target.value)} />
      </label>
      <div className="flex flex-wrap gap-2">
        <button type="button" disabled={!ready || assistant.busy || !input.trim() || input.trim().length > assistantTextLimit}
          onClick={() => void askAssistant()} className="min-h-9 rounded bg-primary-600 px-4 font-semibold text-white disabled:opacity-40">詢問 AI</button>
        {(input || assistant.busy || assistant.messages.length > 0) && <button type="button" onClick={clearChat} className="min-h-9 rounded border px-3">清除</button>}
      </div>
      {pending && !disabled && <p role="status" className="text-amber-700">尚有未處理的輸入或 AI 建議，暫時無法保存或啟動；可按「清除」放棄。</p>}
      {!scope && !disabled && <p className="text-slate-600">保存目前設定後，可詢問 AI。</p>}
      {scope && <>
        {input.trim().length > assistantTextLimit && <p role="status" className="text-amber-700">詢問 AI 最多 {assistantTextLimit} 字，目前 {input.trim().length} 字。</p>}
        {!ready && !disabled && <p className="text-slate-600">詢問 AI 前，請先保存。</p>}
        <AssistantLog assistant={assistant} compact />
        {proposed && <div className="space-y-1 rounded border bg-white p-2 break-words">
          <p className="font-semibold">AI 建議（尚未採用，僅本回合）</p>
          <p>{objectiveLabels[proposed.objective]} · 涉及 {new Set(proposed.targets.map(row => row.demandId)).size} 項需求 · {
            proposed.targets.filter(row => row.limit !== undefined).length} 項目標可放寬</p>
            {operation && <p className="font-medium">{operation}</p>}
            {differences.length > 3 ? <details><summary className="cursor-pointer py-1">查看 {differences.length} 項變更</summary>{changes}</details>
              : differences.length ? changes : !changed && <p>與目前目標相同。</p>}
            {changed && <>
            {input.trim() && <p role="status" className="text-amber-700">有尚未送出的新文字，不能套用這份舊建議；請詢問 AI 或清除。</p>}
            {authorized && <p className="text-amber-700">套用目標會同時取消下列舊授權。</p>}
            <button type="button" disabled={!applicable} onClick={applyProposal} className="min-h-9 rounded border px-3 disabled:opacity-40">套用目標</button>
          </>}
        </div>}
      </>}
      {!demands.length && <p role="status">請先新增服務需求，才能設定目標。</p>}

      <div className="space-y-1 break-words">
        {value.targets.length > 3
          ? <details><summary className="cursor-pointer py-1 font-semibold">目前目標 · {value.targets.length} 項</summary>{currentTargets}</details>
          : <><p className="font-semibold">目前目標 · {value.targets.length} 項</p>{currentTargets}</>}
        <p className="text-slate-600">{objectiveLabels[value.objective]}；最多 {value.maxDecisions} 次決策</p>
      </div>

      {authorized ? <div role="group" aria-label="既有授權（唯讀）" className="space-y-1 rounded border border-amber-300 bg-white p-2 break-words">
        <p className="font-semibold text-amber-700">風險：此目標含既有授權（唯讀），啟動後可能變更網路</p>
        <ul className="list-disc pl-4">{permissions.map(row => <li key={String(row)}>{row}</li>)}</ul>
        {/* 依部署是否開通動態 PCC（N5，TS 29.514 §4.2）提示是本機策略；後端啟動前仍會拒絕。 */}
        {!pccAvailable && policy && <p role="status" className="text-amber-700">本部署未開通動態 PCC（或無法確認）。保留 QoS 授權時啟動會被拒絕。</p>}
        {policy?.trigger === 'onContention' && !value.targets.some(row => row.demandId === policy.protectedDemandId) &&
          <p role="status" className="text-amber-700">受保護需求尚未設定目標，無法明確判斷是否未達標。</p>}
        {policy && policy.trigger !== 'onContention' && Object.values(policy.maxKbps).some(rate => rate < offeredKbps) &&
          <p role="status" className="text-amber-700">至少一個方向的上限低於設定的發送速率（{offeredKbps} kbps）。該方向可能丟包，RTT 探測也可能逾時。</p>}
        {!disabled && <><p role="status">本頁不沿用舊授權：請先按「取消舊授權」，再重新保存，才能啟動。</p>
          <button type="button" onClick={() => onChange({ ...value, ...noAuthorization })} className="min-h-9 rounded border px-3">取消舊授權</button></>}
      </div> : automatic ? <p className="font-medium text-primary-800">
        AI 自動管理 · {policy ? `保護 ${demandName(policy.protectedDemandId!)} · 競爭時 ${demandName(policy.targetDemandId!)} 上限 ${policy.maxKbps.dl} kbps`
          : value.allowReconnect ? '資源調整與重新連線（可能中斷並變更 IP）' : '資源調整'}
      </p> : <p className="text-slate-600">僅監測 · 不變更網路</p>}

      {errors.length > 0 && <ul role="alert" className="list-disc pl-4 text-red-700">{errors.map(row => <li key={row}>{row}</li>)}</ul>}
    </fieldset>
  </section>
}
