import type { ReactNode } from 'react'
import './AgentConversation.css'

type Verdict = 'feasible' | 'infeasible' | 'unknown'
export type AgentMessage = { key: string | number; role: string; name: string; assessment: Verdict; summary?: string; text?: string; meta?: ReactNode }

const verdicts = {
  feasible: { label: '可行', mark: 'M5 12.5l4.5 4.5L19 7.5' },
  infeasible: { label: '不可行', mark: 'M7 7l10 10M17 7L7 17' },
  unknown: { label: '待確認', mark: 'M9 9a3 3 0 115 2.2c-1.3.9-2 1.4-2 3M12 18.5h.01' },
}
// 頭像僅供辨識角色；名稱一律以文字併列。
const avatars: Record<string, string> = {
  capacity_deployment: 'M4 4h16v6H4zM4 14h16v6H4zM8 7h.01M8 17h.01M12 7h4M12 17h4',
  qos_policy: 'M12 3l8 3v6c0 4.5-3.5 7.5-8 9-4.5-1.5-8-4.5-8-9V6zM8 10h8M8 14h8M10 8.5v3M14 12.5v3',
  session_continuity: 'M10 14a4 4 0 005.7 0l3-3a4 4 0 00-5.7-5.700l-1.5 1.5M14 10a4 4 0 00-5.700 0l-3 3a4 4 0 005.700 5.700l1.500-1.500',
  planner: 'M11 4l2 6 6 2-6 2-2 6-2-6-6-2 6-2zM19 3v4M17 5h4',
}
const fallback = 'M4 5h16v11H9l-5 4z'
// 用判定欄位產生摘要。原始評估只在展開時顯示，保留單位、限制和上下文。
const assessments: Record<string, Record<Verdict, string>> = {
  capacity_deployment: { feasible: '從資源容量來看，部署可行。', infeasible: '目前的資源條件不支持這次部署。', unknown: '還無法確認部署所需的容量。' },
  qos_policy: { feasible: '服務品質方案可行。', infeasible: '目前的方案未通過品質評估。', unknown: '還無法確認能否滿足品質目標。' },
  session_continuity: { feasible: '連線方案通過可行性評估。', infeasible: '連線方案未通過可行性評估。', unknown: '還無法確認連線能否維持。' },
}

const Svg = ({ d }: { d: string }) => <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.9"
  strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={d} /></svg>
const Avatar = ({ role }: { role: string }) => <span className={`agc-avatar agc-role-${role}`}><Svg d={avatars[role] ?? fallback} /></span>
const Pill = ({ assessment, children }: { assessment: Verdict; children?: ReactNode }) =>
  <span className={`agc-pill agc-${assessment}`}><Svg d={verdicts[assessment].mark} />{children}{verdicts[assessment].label}</span>

// 行內元素：可放在按鈕內。
export function AgentBadges({ messages }: { messages: AgentMessage[] }) {
  return <span className="agc-badges">{messages.map(m => <span key={m.key} className="agc-badge">
    <Avatar role={m.role} /><Pill assessment={m.assessment}>{m.name.replace('代理', '').trim()} </Pill>
  </span>)}</span>
}

function Bubble({ name, assessment, summary, text, meta, status }: {
  name: string; status?: string; assessment?: Verdict; summary?: string; text?: string; meta?: ReactNode
}) {
  const body = <>
    <span className="agc-head"><strong>{name}</strong>{assessment ? <Pill assessment={assessment} /> : <span>{status ?? '決策摘要'}</span>}
      {text && <span className="agc-expand"><span className="sr-only">查看完整理由</span><Svg d="M6 9l6 6 6-6" /></span>}
    </span>
    {summary && <span>{summary}</span>}
  </>
  return text ? <details className="agc-bubble"><summary>{body}</summary><p>{text}</p></details>
    : <div className="agc-bubble">{body}{meta && <div className="agc-meta">{meta}</div>}</div>
}

export function AgentConversation({ messages, planner }: { messages: AgentMessage[]; planner?: { name: string; summary: string; text?: string; status?: string } }) {
  return <div className="agc">
    <ul className="agc-tally" aria-label={`評估分布，共 ${messages.length} 則`}>
      {(Object.keys(verdicts) as Verdict[]).map(key => {
        const count = messages.filter(m => m.assessment === key).length
        return <li key={key} className={`agc-${key}`}><Svg d={verdicts[key].mark} /><span>{verdicts[key].label}</span><b>{count}</b></li>
      })}
    </ul>
    <ol className="agc-thread" aria-label="對話紀錄">
      {messages.map(m => <li key={m.key} className="agc-turn">
        <Avatar role={m.role} />
        <Bubble name={m.name} assessment={m.assessment} text={m.text} meta={m.meta} summary={m.summary ?? assessments[m.role]?.[m.assessment]} />
      </li>)}
      {planner && <li className="agc-turn agc-planner">
        <Avatar role="planner" />
        <Bubble {...planner} />
      </li>}
    </ol>
  </div>
}
