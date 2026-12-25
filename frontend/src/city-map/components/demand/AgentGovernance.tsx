import { useEffect, useState } from 'react'
import { decideApproval, readAgentAudit, readAgents, readApprovals, setAgentActive, type Agent, type Approval, type AuditEvent } from '../../../services/intent/agentGovernance'

const dates = new Intl.DateTimeFormat('zh-TW', { dateStyle: 'short', timeStyle: 'medium' })
const date = (seconds: number) => dates.format(new Date(seconds * 1000))

export function AgentGovernance({ running }: { running: boolean }) {
  const [open, setOpen] = useState(false)
  const [agents, setAgents] = useState<Agent[]>()
  const [events, setEvents] = useState<AuditEvent[]>()
  const [pending, setPending] = useState<Approval[]>([])
  const [loadFailed, setLoadFailed] = useState(false)
  const [actionFailed, setActionFailed] = useState(false)
  const [busy, setBusy] = useState(false)
  const [reload, setReload] = useState(0)

  useEffect(() => {
    if (!running && !open) {
      setPending([])
      setLoadFailed(false)
      return
    }
    const abort = new AbortController()
    let loading = false
    async function load() {
      if (loading) return
      loading = true
      const tasks = [readApprovals(abort.signal).then(rows => { if (!abort.signal.aborted) setPending(rows) })]
      if (open) tasks.push(
        readAgents(abort.signal).then(rows => { if (!abort.signal.aborted) setAgents(rows) }),
        readAgentAudit(abort.signal).then(rows => { if (!abort.signal.aborted) setEvents(rows) }),
      )
      const results = await Promise.allSettled(tasks)
      loading = false
      if (!abort.signal.aborted) setLoadFailed(results.some(result => result.status === 'rejected'))
    }
    void load()
    const timer = running ? setInterval(() => void load(), 3000) : undefined
    return () => { abort.abort(); clearInterval(timer) }
  }, [running, open, reload])

  async function act(action: () => Promise<void>) {
    setBusy(true)
    setActionFailed(false)
    try { await action() }
    catch { setActionFailed(true) }
    finally { setBusy(false); setReload(n => n + 1) }
  }

  return <details data-testid="agent-governance" className="space-y-2 rounded border p-3 text-xs" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary className="font-bold">代理治理{pending.length > 0 && <span role="status" className="ml-2 text-amber-700">{pending.length} 項待核准</span>}</summary>
    {loadFailed && <p role="alert" className="text-red-700">治理資料讀取失敗，顯示內容可能不是最新。</p>}
    {actionFailed && <p role="alert" className="text-red-700">操作結果未確認，請核對最新狀態後再操作。</p>}
    <button type="button" disabled={busy} onClick={() => setReload(n => n + 1)} className="min-h-9 rounded border px-3">重新整理</button>
    {pending.length > 0 && <section className="space-y-2" aria-label="待核准決策">
      <h4 className="font-bold">待核准決策</h4>
      {pending.map(row => {
        const expired = row.expiresAt * 1000 <= Date.now()
        return <div key={row.roundId + row.decisionId} className="space-y-1 rounded border p-2 break-all">
          <p>代理 {row.agentId}</p>
          <p>回合 {row.roundId} · 決策 {row.decisionId}</p>
          <p>理由 {row.reason}</p>
          <p>影響需求 {row.affectedDemands.join('、') || '無'}</p>
          <dl>{Object.entries(row.choice).map(([key, value]) => <div key={key} className="flex gap-2"><dt>{key}</dt><dd>{String(value)}</dd></div>)}</dl>
          <p>期限 {date(row.expiresAt)}{expired && ' · 已逾期'}</p>
          <button type="button" disabled={busy || expired} onClick={() => void act(() => decideApproval(row, true))} className="min-h-9 rounded bg-emerald-700 px-4 font-semibold text-white disabled:opacity-40">核准</button>
          <button type="button" disabled={busy || expired} onClick={() => void act(() => decideApproval(row, false))} className="ml-2 min-h-9 rounded border px-3">拒絕</button>
        </div>
      })}
    </section>}
    {open && <>
      <section className="space-y-2" aria-label="代理清單">
        <h4 className="font-bold">代理清單</h4>
        {agents?.length === 0 && <p>沒有代理。</p>}
        {agents?.map(agent => <div key={agent.id} className="space-y-1 rounded border p-2 break-all">
          <p className="font-semibold">{agent.id} · {agent.active ? '已啟用' : '已停用'}</p>
          <p>角色 {agent.role} · 領域 {agent.domain}</p>
          <p>能力 {agent.capabilities.join('、') || '無'}</p>
          <p>範圍 {agent.scopes.join('、') || '無'}</p>
          <button type="button" disabled={busy} aria-label={(agent.active ? '停用 ' : '啟用 ') + agent.id} onClick={() => void act(() => setAgentActive(agent.id, !agent.active))} className="min-h-9 rounded border px-3">{agent.active ? '停用' : '啟用'}</button>
        </div>)}
      </section>
      <details>
        <summary>稽核紀錄</summary>
        {events?.length === 0 && <p>尚無紀錄。</p>}
        <ul className="max-h-64 space-y-1 overflow-auto">{events?.map(row => <li key={row.id} className="break-all">
          {date(row.at)} · {row.event} · {row.agent_id}
          {row.action && ` · 動作 ${row.action}`}{row.run && ` · 執行 ${row.run}`}{row.decision && ` · 決策 ${row.decision}`}{row.reason && ` · 理由 ${row.reason}`}
        </li>)}</ul>
      </details>
    </>}
  </details>
}
