import { useEffect, useId, useRef, useState, type ReactNode } from 'react'
import type { ManagementDecision } from '../../services/intent/managementReport'
import './activity-timeline.css'

export type Tone = 'ok' | 'warn' | 'bad' | 'idle'
export type StageKey = 'monitor' | 'discuss' | 'plan' | 'resource' | 'verify'
// detail 省略代表沒有紀錄可展開。
export type Stage = { key: StageKey; title: string; summary: ReactNode; seconds?: number; chip?: string; tone?: Tone; detail?: ReactNode }
export type DecisionView = { id: string; tab: string; headline: string; pill: string; tone: Tone; sub?: string; stages: Stage[]; tools?: ReactNode; history?: ReactNode }

const paths = {
  spark: 'M10.5 3l2.4 7.1L20 12.5l-7.1 2.4-2.4 7.1-2.4-7.1L1 12.5l7.1-2.4zM19 1v6M16 4h6',
  monitor: 'M3 12h4l3-8 4 16 3-8h4',
  discuss: 'M4 4h16v12H9l-5 4zM8 9h8M8 12h5',
  resource: 'M3 4h18v16H3zM7 9l3 3-3 3M12 15h5',
  verify: 'M5 12l5 5 9-10',
  server: 'M3 3h18v7H3zM3 14h18v7H3zM7 6.5h.1M7 17.5h.1M12 6.5h5M12 17.5h5',
  close: 'M6 6l12 12M6 18L18 6',
  clock: 'M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0M12 7v5l3 2',
  alert: 'M12 6v8M12 18h.01',
  go: 'M9 5l7 7-7 7',
}
const Icon = ({ path }: { path: keyof typeof paths }) => <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor"
  strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={paths[path]} /></svg>

export function ToolRecord({ row, state, times, result }: {
  row: ManagementDecision; state?: string; times?: [string, number][]; result: string
}) {
  const { command, delegation, change } = row
  const peak = Math.max(...(times ?? []).map(([, seconds]) => seconds), 0)
  const ready = command?.readyReplicas
  const match = ready != null && command && ready === command.replicas
  const problem = row.failedPhase === 'execution' || (ready != null && !match)
    || (delegation && ['rejected', 'escalated', 'cancelled'].includes(delegation.state))
  const tone = problem ? 'bad' : match && (!delegation || delegation.state === 'completed') ? 'ok' : 'idle'
  return <div className="aid-record">
    {delegation && <div className="aid-route">
      <span><i className="aid-plan-icon"><Icon path="spark" /></i>規劃代理</span>
      <span className="aid-bridge">{state}<i aria-hidden="true" /></span>
      <span><i className="aid-tool-icon"><Icon path="resource" /></i>{delegation.agent === 'resource' ? '資源代理' : delegation.agent}</span>
    </div>}
    {command ? <div className="aid-command">
      <div className="aid-target">
        <Icon path="server" /><strong>{command.deployment}</strong>
        <span className={`aid-pill aid-${tone}`}><Icon path={tone === 'ok' ? 'verify' : tone === 'bad' ? 'alert' : 'clock'} />{ready == null || problem ? result : '副本相符'}</span>
      </div>
      <div className="aid-replicas">
        {change?.deployment === command.deployment && <><span>調整前<b>{change.previousReplicas}</b></span><Icon path="go" /></>}
        <span>目標副本<b>{command.replicas}</b></span><Icon path="go" />
        <span>執行時就緒<b>{ready ?? '—'}</b></span>
      </div>
      <code>{command.kind} {command.deployment} replicas={command.replicas}</code>
    </div> : <p>{result}</p>}
    {!!times?.length && <div className="aid-durations">
      <strong><Icon path="clock" />各階段耗時</strong>
      {times.map(([phase, seconds]) => <div className="aid-bar" key={phase}>
        <span>{phase}</span><i aria-hidden="true"><i style={{width: peak ? `${100 * seconds / peak}%` : 0}} /></i>
        <b>{seconds.toFixed(1)} 秒</b>
      </div>)}
    </div>}
  </div>
}

export function AiDecisionCard({ views, initial, duration, children }: { views: DecisionView[]; initial?: string; duration?: string; children?: ReactNode }) {
  const [picked, setPicked] = useState<string>()
  const [open, setOpen] = useState<{ view: string; key: StageKey | 'tools' }>()
  const titleId = useId()
  const dialog = useRef<HTMLDialogElement>(null)
  const opener = useRef<HTMLElement>()
  const view = views.find(row => row.id === picked) ?? views.find(row => row.id === initial) ?? views[views.length - 1]
  const shown = open && views.find(row => row.id === open.view)
  const stage = shown?.stages.find(row => row.key === open!.key)
  const content = open?.key === 'tools' ? shown?.tools : stage?.detail
  const records = open?.key === 'discuss' ? views.filter(v => v.stages.some(s => s.key === 'discuss' && s.detail))
    : open?.key === 'tools' ? views.filter(v => v.tools) : []
  useEffect(() => { dialog.current?.scrollTo(0, 0) }, [open?.view])
  useEffect(() => {
    if (!content) dialog.current?.close()
    else if (!dialog.current?.open) dialog.current?.showModal()
  }, [content])
  const show = (key: StageKey | 'tools') => (event: { currentTarget: HTMLElement }) => {
    opener.current = event.currentTarget
    setOpen({ view: view.id, key })
  }
  const discussion = view?.stages.find(row => row.key === 'discuss')?.detail

  return <div className="aid">
    <div className="aid-head">
      <span className="aid-brand"><Icon path="spark" />AI 決策</span>
      <span className="aid-meta">{duration && <small>{duration}</small>}{view && <span className={`aid-pill aid-${view.tone}`}>{view.tone === 'ok' && <Icon path="verify" />}{view.pill}</span>}</span>
    </div>
    <div className="aid-body">
      {views.length > 1 && <div className="aid-tabs" role="group" aria-label="決策紀錄">
        {views.map(row => <button key={row.id} type="button" aria-pressed={row.id === view.id} onClick={() => setPicked(row.id)}>{row.tab}</button>)}
      </div>}
      {view && <>
        <p className="aid-headline">{view.headline}</p>
        {view.sub && <p className="aid-sub">{view.sub}</p>}
        {view.stages.length > 0 && <ol className="aid-stages" aria-label="決策步驟">
          {view.stages.map(row => {
            const body = <>
              <span className="aid-row"><span className="aid-title">{row.title}</span>
                <span className="aid-time">{row.seconds !== undefined && `${row.seconds.toFixed(1)} 秒`}{row.detail ? <Icon path="go" /> : null}</span></span>
              <span className="aid-summary">{row.summary}</span>
              {row.chip && <code className="aid-chip">{row.chip}</code>}
            </>
            return <li key={row.key} className={`aid-stage aid-stage-${row.key}`}>
              <span className={`aid-icon${row.detail ? row.tone ? ` aid-${row.tone}` : '' : ' aid-idle'}`}>
                <Icon path={row.key === 'plan' ? 'spark' : row.key === 'verify' && row.tone !== 'ok' ? 'alert' : row.key} /></span>
              {row.detail ? <button type="button" className="aid-content" aria-haspopup="dialog" onClick={show(row.key)}>{body}</button>
                : <span className="aid-content">{body}</span>}
            </li>
          })}
        </ol>}
      </>}
      {view?.history}
      {children}
    </div>
    {(discussion || view?.tools) && <div className="aid-foot">
      {discussion ? <button type="button" aria-haspopup="dialog" onClick={show('discuss')}><Icon path="discuss" />代理討論<Icon path="go" /></button> : <span />}
      {view.tools && <button type="button" aria-haspopup="dialog" onClick={show('tools')}><Icon path="resource" />工具紀錄<Icon path="go" /></button>}
    </div>}
    <dialog ref={dialog} className="aid-dialog" aria-labelledby={titleId}
      onClick={event => { if (event.target === event.currentTarget) event.currentTarget.close() }}
      onClose={() => { setOpen(undefined); opener.current?.focus() }}>
      {content && <div>
        <div className="aid-dialog-head">
          <h5 id={titleId}>
            {open!.key === 'tools' ? <Icon path="resource" /> : open!.key === 'discuss' && <Icon path="discuss" />}
            {open!.key === 'tools' ? '工具紀錄' : stage!.title}
          </h5>
          {records.length > 1 && <select aria-label="切換決策紀錄" value={shown!.id}
            onChange={event => setOpen({ view: event.target.value, key: open!.key })}>
            {records.map(row => <option key={row.id} value={row.id}>{row.tab}</option>)}
          </select>}
          {stage?.seconds != null && <span className="aid-elapsed"><Icon path="clock" />{stage.seconds.toFixed(1)} 秒</span>}
          <button type="button" aria-label="關閉" autoFocus onClick={() => dialog.current?.close()}><Icon path="close" /></button>
        </div>
        <div key={shown!.id} className="aid-dialog-body">{content}</div>
      </div>}
    </dialog>
  </div>
}
