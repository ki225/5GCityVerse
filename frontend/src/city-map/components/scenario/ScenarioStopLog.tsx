import { useEffect, useRef, useState } from 'react'
import { useScenarioFlow } from '../../../onprem/components/OnpremRuntime/ScenarioFlowContext'
import { useOnpremScenario } from '../../../onprem/components/OnpremRuntime/ScenarioContext'
import type { ScenarioStopRecord } from '../../../onprem/components/OnpremRuntime/useScenarioStopLog'

const stamp = (value: number) => new Date(value).toLocaleTimeString('zh-TW', {hour12: false})
const levels = {info: '進度', success: '完成', warning: '注意', error: '錯誤'}
export function ScenarioStopLog() {
 const flow = useScenarioFlow(), adapter = useOnpremScenario()!
 if (!flow.stopLog) return null
 const stale = flow.stopLog.status === 'waiting' && (flow.connection.error || adapter.blockingError === true
  || flow.connection.receivedAt > 0 && adapter.now - flow.connection.receivedAt > 20000)
 return <ScenarioStopLogView key={flow.stopLog.key} record={flow.stopLog} now={adapter.now} stale={stale}/>
}
export function ScenarioStopLogView({record, now, stale = false}: {record: ScenarioStopRecord; now: number; stale?: boolean}) {
 const [open, setOpen] = useState(false), [raw, setRaw] = useState(false)
 const [following, setFollowing] = useState(true), [unread, setUnread] = useState(false), [copyState, setCopyState] = useState('')
 const viewport = useRef<HTMLDivElement>(null), autoOpened = useRef(false)
 const latest = record.entries[record.entries.length - 1]
 const waitingLong = record.status === 'waiting' && now - record.updatedAt >= 90000
 const attention = record.status === 'failed' || waitingLong
 useEffect(() => { if (attention && !autoOpened.current) { autoOpened.current = true; setOpen(true) } }, [attention])
 useEffect(() => {
  if (open && following && viewport.current) { viewport.current.scrollTop = viewport.current.scrollHeight; setUnread(false) }
  else if (latest) setUnread(true)
 }, [latest?.id, open, following, raw])
 useEffect(() => { if (!copyState) return; const timer = setTimeout(() => setCopyState(''), 3000); return () => clearTimeout(timer) }, [copyState])
 async function copy() {
  const text = [`停止日誌 · ${record.roundId ?? '排隊情境'}`, ...record.entries.map(row => `${new Date(row.at).toISOString()} [${row.source === 'server' ? '後端回報' : '本頁操作'}] [${levels[row.level]}] ${row.message}${raw ? '\n' + JSON.stringify(row.detail) : ''}`)].join('\n')
  try { await navigator.clipboard.writeText(text); setCopyState('已複製') } catch { setCopyState('無法複製，請選取日誌文字複製') }
 }
 const status = record.status === 'completed' ? '已停止' : record.status === 'failed' ? '需要處理' : stale ? '等待更新' : '正在停止'
 return <section className="experiment-stop-log" data-status={record.status} aria-label="停止與資源清理日誌" data-testid="scenario-stop-log">
  <button type="button" className="experiment-log-toggle" aria-expanded={open} aria-controls="scenario-stop-log-content" onClick={() => setOpen(value => !value)}>
   <span aria-hidden="true" className="experiment-disclosure">{open ? '▾' : '▸'}</span>
   <span className="experiment-log-summary"><span><strong>停止日誌</strong><span className="experiment-status-badge">{status}</span></span><span className="experiment-log-latest">{latest?.message ?? '等待第一筆停止紀錄'}</span></span>
   <span className="experiment-log-count">{record.entries.length} 筆</span>
  </button>
  <div id="scenario-stop-log-content" hidden={!open}>
   <div className="experiment-log-toolbar">
    <div role="group" aria-label="日誌顯示方式"><button type="button" aria-pressed={!raw} onClick={() => setRaw(false)}>操作進度</button><button type="button" aria-pressed={raw} onClick={() => setRaw(true)}>原始回報</button></div>
    <button type="button" onClick={() => void copy()}>複製日誌</button>
   </div>
   <p className="experiment-log-explanation">記錄本頁取得的清理狀態變化；時間為本頁記錄時間。原始回報保留後端進度欄位。</p>
   {record.omitted > 0 && <p className="experiment-log-explanation">已保留最近 300 筆，較早的 {record.omitted} 筆已移出本頁。</p>}
   <div ref={viewport} className="experiment-log-viewport" tabIndex={0} role="region" aria-label="停止日誌內容" onScroll={event => {
    const element = event.currentTarget, atBottom = element.scrollHeight - element.scrollTop - element.clientHeight < 24
    setFollowing(atBottom); if (atBottom) setUnread(false)
   }}>
    <ol>{record.entries.map(row => <li key={row.id} data-level={row.level}>
     <time dateTime={new Date(row.at).toISOString()}>{stamp(row.at)}</time><span className="experiment-log-level">{levels[row.level]}</span>
     <div><span>{row.message}</span><small>{row.source === 'server' ? '後端回報' : '本頁操作'}</small>{raw && <pre>{JSON.stringify(row.detail, null, 2)}</pre>}</div>
    </li>)}</ol>
   </div>
   <div className="experiment-log-footer"><span role="status">{copyState || (stale ? '更新暫時中斷，保留已取得紀錄' : waitingLong ? '等待回應較久，尚未確認釋放' : record.status === 'completed' ? '已保留本次停止紀錄' : `最後進度：${stamp(record.updatedAt)}`)}</span>
    <button type="button" aria-pressed={following} onClick={() => { setFollowing(value => !value); if (!following) setUnread(false) }}>{following ? '✓ 跟隨最新' : unread ? '有新日誌 ↓' : '跟隨最新日誌 ↓'}</button>
   </div>
  </div>
 </section>
}
