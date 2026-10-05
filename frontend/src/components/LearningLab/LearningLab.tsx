import { useEffect, useMemo, useRef, useState } from 'react'
import { AgentPanel, decisionModelLabel, hasConfigurationOnlyAction } from '../AgentPanel/AgentPanel'
import { SliceDashboard } from '../Dashboard/SliceDashboard'
import { EventConsole } from '../EventConsole/EventConsole'
import { Free5gcWebuiLink } from '../Free5gcWebuiLink/Free5gcWebuiLink'
import { useLocale, type Locale } from '../../i18n'
import { useAppStore } from '../../store/appStore'
import { LearningTopology } from './LearningTopology'
import { capabilityIsAvailable, capabilityLabel, runtimeProfile, runtimeTargetLabel } from '../../services/runtimeConfig'
import { getRuntimeStatus } from '../../services/api'
import { useOnpremScenario } from '../../onprem/components/OnpremRuntime/ScenarioContext'
import { onpremJourneyStep, OnpremPolicyPanel, OnpremRoundEvidence, OnpremRoundOutcome } from '../../onprem/components/OnpremRuntime/ScenarioPanels'
import { PersistentFleetPanel } from '../../onprem/components/OnpremRuntime/OnpremRuntime'

type LearningLabProps = {
  locale: Locale
  setLocale: (locale: Locale) => void
  onOpenLearning: () => void
  runtimeBusy: boolean
}

type JourneyStep = 1 | 2 | 3 | 4 | 5

const STEPS: Array<{ id: JourneyStep; zh: string; en: string }> = [
  { id: 1, zh: '設定情境', en: 'Scenario' },
  { id: 2, zh: '選擇策略', en: 'Strategy' },
  { id: 3, zh: '基準模擬', en: 'Baseline' },
  { id: 4, zh: '分析與套用', en: 'Analyse & apply' },
  { id: 5, zh: '比較成效', en: 'Outcomes' },
]

export function deriveJourneyStep({ isSimulating, activeCount, hasDecision, reportReady, blocked = false }: { isSimulating: boolean; activeCount: number; hasDecision: boolean; reportReady: boolean; blocked?: boolean }): JourneyStep {
  if (blocked) return 2
  if (reportReady) return 5
  if (hasDecision) return 4
  if (isSimulating || activeCount > 0) return 3
  return 1
}

export function shouldAutoAdvanceToOutcomes(blocked: boolean): boolean {
  return !blocked
}

export function LearningLab({ locale, setLocale, onOpenLearning, runtimeBusy }: LearningLabProps) {
  const { text } = useLocale()
  const onprem = useOnpremScenario()
  const {
    wsConnected, free5gcStatus, metrics, activeScenarios, isSimulating, agentDecision,
    roundReportReady, orchestrationStage, runtimePrime, submittedSliceStrategy, sliceStrategy,
    agentLog, runtimeStatus, setRuntimeStatus,
  } = useAppStore()
  const blocked = orchestrationStage === 'blocked' || orchestrationStage === 'runtime_blocked' || runtimePrime?.status === 'error'
  const blockedRef = useRef(blocked)
  blockedRef.current = blocked
  const derivedStep = onprem ? onpremJourneyStep(onprem.snapshot?.stage) : deriveJourneyStep({ isSimulating, activeCount: activeScenarios.length, hasDecision: Boolean(agentDecision), reportReady: roundReportReady, blocked })
  const onpremAborted = onprem?.snapshot?.executionOutcome === 'failed' || onprem?.snapshot?.executionOutcome === 'cancelled'
  const [activeStep, setActiveStep] = useState<JourneyStep>(derivedStep)
  const [engineeringOpen, setEngineeringOpen] = useState(false)

  useEffect(() => setActiveStep(derivedStep), [derivedStep])

  useEffect(() => {
    let stopped = false
    getRuntimeStatus()
      .then((status) => {
        if (!stopped) setRuntimeStatus(status)
      })
      .catch(() => undefined)
    return () => {
      stopped = true
    }
  }, [setRuntimeStatus])

  const unlocked = useMemo(() => new Set<JourneyStep>([
    1,
    2,
    ...(derivedStep >= 3 ? [3] as JourneyStep[] : []),
    ...(derivedStep >= 4 ? [4] as JourneyStep[] : []),
    ...(derivedStep >= 5 ? [5] as JourneyStep[] : []),
  ]), [derivedStep])
  const strategy = submittedSliceStrategy ?? sliceStrategy
  const sessionName = onprem ? text('真實 UE 情境 · 共用 0–500 額度', 'Actual UE scenarios · shared 0–500 budget') : activeScenarios.length
    ? activeScenarios.map((scenario) => scenario.label).join(' × ')
    : text('一般市民基礎流量', 'City-resident baseline')
  const latestEnd = onprem ? 0 : activeScenarios.reduce((end, scenario) => Math.max(end, scenario.endsAt), 0)
  const remainingSeconds = Math.max(0, Math.ceil((latestEnd - Date.now()) / 1000))
  const evidence = onprem ? (onprem.fresh ? `snapshot ${onprem.snapshot?.sequence}` : text('等待新鮮量測', 'awaiting fresh observation')) : metrics?.evidenceLevel || metrics?.dataSource || text('等待量測', 'awaiting measurement')
  const runtimeLabel = runtimeTargetLabel(runtimeStatus)
  const onPremProfile = (runtimeStatus?.mode || runtimeProfile()) === 'onprem'
  const kubernetesLabel = onprem ? text('UE 控制器（獨立來源）', 'UE controller (separate source)') : onPremProfile ? 'Kubernetes' : 'AWS EKS'
  const kubernetesStatus = capabilityLabel(runtimeStatus?.kubernetes, metrics ? metrics.dataSource || 'unknown' : 'pending')
  const kubernetesAvailable = capabilityIsAvailable(runtimeStatus?.kubernetes) && metrics?.dataSource !== 'unavailable'
  const aiStatus = runtimeStatus?.ai ? `AI ${capabilityLabel(runtimeStatus.ai)}` : 'AI pending'

  return (
    <div className="min-h-screen bg-[linear-gradient(180deg,#fbfdff_0%,#f2f6fc_42%,#edf3fa_100%)] text-slate-900">
      <header className="sticky top-0 z-40 border-b border-slate-200 bg-white/95 px-4 py-3 shadow-sm backdrop-blur-xl sm:px-7">
        <div className="mx-auto flex max-w-[1720px] flex-wrap items-center justify-between gap-3">
          <div className="flex min-w-0 items-center gap-4">
            <span className="text-xl font-black tracking-tight text-blue-700 sm:text-2xl">5GCityVerse</span>
            <span className="hidden h-7 w-px bg-slate-200 sm:block" />
            <div><b className="block text-sm text-slate-700">{text('B5G Network Slicing 學習實驗室', 'B5G Network Slicing Learning Lab')}</b><small className="text-[10px] text-slate-500">{runtimeLabel} · {aiStatus}</small></div>
          </div>
          <div className="flex flex-wrap items-center justify-end gap-2 text-[10px] font-bold">
            <StatusChip label={onprem ? 'Native snapshot' : 'free5GC'} ok={onprem ? onprem.fresh : free5gcStatus?.connected === true} />
            <StatusChip label="WebSocket" ok={wsConnected} />
            <StatusChip label={`${kubernetesLabel}: ${kubernetesStatus}`} ok={kubernetesAvailable} pending={!runtimeStatus && !metrics} />
            <button type="button" onClick={onOpenLearning} className="min-h-10 rounded-xl border border-blue-200 bg-blue-50 px-3 text-blue-700 hover:bg-blue-100">{text('認識 5GC NF', 'Learn 5GC NFs')}</button>
            <button type="button" onClick={() => setEngineeringOpen(true)} className="min-h-10 rounded-xl border border-slate-300 bg-slate-900 px-3 text-white hover:bg-slate-700">{text('工程資訊', 'Engineering')}</button>
            <div className="flex rounded-xl border border-slate-200 bg-slate-50 p-0.5" aria-label="Language / 語言"><button type="button" onClick={() => setLocale('zh-TW')} className={`min-h-9 rounded-lg px-2 ${locale === 'zh-TW' ? 'bg-blue-600 text-white' : 'text-slate-600'}`}>中文</button><button type="button" onClick={() => setLocale('en')} className={`min-h-9 rounded-lg px-2 ${locale === 'en' ? 'bg-blue-600 text-white' : 'text-slate-600'}`}>EN</button></div>
          </div>
        </div>
      </header>

      {runtimeBusy && <div className="mx-auto mt-3 max-w-[1680px] rounded-xl border border-amber-300 bg-amber-50 px-4 py-3 text-sm text-amber-900" role="status">{text('另一個瀏覽器分頁正在使用共享 free5GC 核網；本分頁不會載入對方的事件流量。', 'Another browser tab is using the shared free5GC core; this tab will not load its event traffic.')}</div>}

      <main className="mx-auto max-w-[1720px] px-3 py-4 sm:px-6">
        <section className="mb-4 flex flex-wrap items-center gap-3 rounded-2xl border border-slate-200 bg-white px-4 py-3 shadow-sm" aria-label={text('實驗執行狀態', 'Experiment runtime status')}>
          <div className="grid h-10 w-10 place-items-center rounded-xl bg-violet-100 text-lg text-violet-700">⌁</div>
          <div className="min-w-0"><b className="block max-w-[680px] truncate text-sm text-slate-900">{sessionName}</b><small className="text-[10px] text-slate-500">{text('學習任務：讓每個服務守住自己的 SLA', 'Learning task: protect each service SLA')}</small></div>
          <span className="hidden h-7 w-px bg-slate-200 md:block" />
          <div className="flex items-center gap-2 text-xs"><i className={`h-2.5 w-2.5 rounded-full ${!onprem && isSimulating ? 'animate-pulse bg-emerald-500' : 'bg-slate-300'}`} /><span className="font-semibold text-slate-600">{onprem ? onprem.snapshot?.stage ?? 'verification_unavailable' : stageLabel(orchestrationStage, text)}</span></div>
          {latestEnd > 0 && <span className="rounded-full border border-slate-200 bg-slate-50 px-2.5 py-1 font-mono text-[10px] font-bold text-slate-700">{Math.floor(remainingSeconds / 60).toString().padStart(2, '0')}:{(remainingSeconds % 60).toString().padStart(2, '0')}</span>}
          {onprem && <OnpremRoundOutcome snapshot={onprem.snapshot} />}
          <span className="ml-auto rounded-full border border-blue-200 bg-blue-50 px-2.5 py-1 text-[9px] font-bold text-blue-700">{text('證據：', 'Evidence: ')}{evidence}</span>
        </section>

        {onprem && <PersistentFleetPanel locale={locale} />}

        <div className="grid gap-4 xl:h-[calc(100vh-176px)] xl:min-h-[720px] xl:grid-cols-2 xl:items-stretch">
          <LearningTopology />
          <section className="flex min-h-0 min-w-0 flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-[0_14px_40px_rgba(35,58,100,.09)]" aria-label={text('五步實驗流程', 'Five-step experiment journey')}>
            <nav className="grid shrink-0 grid-cols-5 border-b border-slate-200 bg-slate-50" aria-label={text('實驗步驟', 'Experiment steps')}>
              {STEPS.map((step) => {
                const enabled = unlocked.has(step.id)
                const selected = activeStep === step.id
                // Navigation advancement is not proof that aborted native stages succeeded.
                const done = step.id < derivedStep && !onpremAborted
                return <button key={step.id} type="button" disabled={!enabled} onClick={() => setActiveStep(step.id)} className={`relative min-w-0 px-1 py-3 text-center transition sm:px-2 ${selected ? 'bg-white text-violet-700' : enabled ? 'text-slate-500 hover:bg-white/70' : 'cursor-not-allowed text-slate-300'}`} aria-current={selected ? 'step' : undefined}><span className={`mx-auto grid h-7 w-7 place-items-center rounded-full border text-[10px] font-black ${selected ? 'border-violet-600 bg-violet-600 text-white' : done ? 'border-emerald-300 bg-emerald-100 text-emerald-700' : 'border-slate-300 bg-white'}`}>{done ? '✓' : step.id}</span><span className="mt-1 block truncate text-[9px] font-bold sm:text-[10px]">{text(step.zh, step.en)}</span>{selected && <i className="absolute inset-x-3 bottom-0 h-0.5 rounded-full bg-violet-600" />}</button>
              })}
            </nav>
            <div className="min-h-[650px] flex-1 overflow-y-auto overscroll-contain bg-slate-50/35 p-3 sm:p-4 xl:min-h-0">
              {!onprem && <StepHeader step={activeStep} strategy={strategy} runtimeObserved={runtimePrime?.observedBeforePlanning === true} />}
              <div hidden={activeStep !== 1 && activeStep !== 2}><EventConsole /></div>
              <div hidden={activeStep !== 3}>{onprem ? <OnpremRoundEvidence adapter={onprem} /> : <BaselinePanel />}</div>
              <div hidden={activeStep !== 4 || (!onprem && strategy !== 'ai')}>{onprem ? <OnpremPolicyPanel /> : <AgentPanel onReportGenerated={() => {
                if (shouldAutoAdvanceToOutcomes(blockedRef.current)) setActiveStep(5)
              }} />}</div>
              {!onprem && <div hidden={activeStep !== 4 || strategy === 'ai'}><NonAiSummary strategy={strategy} /></div>}
              <div hidden={activeStep !== 5} className="space-y-3">{onprem ? <OnpremPolicyPanel /> : <><OutcomeReportPanel /><SliceDashboard /></>}</div>
            </div>
          </section>
        </div>
      </main>

      {engineeringOpen && (onprem ? <div role="dialog" aria-label="Native runtime evidence" className="fixed inset-0 z-50 overflow-auto bg-slate-950/60 p-6"><div className="mx-auto max-w-2xl rounded-xl bg-white p-5"><button type="button" onClick={() => setEngineeringOpen(false)} className="mb-3 min-h-11 px-4">{text('關閉', 'Close')}</button><OnpremRoundEvidence adapter={onprem} /></div></div> : <EngineeringDrawer onClose={() => setEngineeringOpen(false)} agentLog={agentLog} />)}
    </div>
  )
}

function StepHeader({ step, strategy, runtimeObserved }: { step: JourneyStep; strategy: string; runtimeObserved: boolean }) {
  const { text } = useLocale()
  const copy = {
    1: [text('今天的城市發生什麼事？', 'What is happening in the city?'), text('選擇一個或多個情境並設定規模。', 'Choose one or more scenarios and set their scale.')],
    2: [text('同一個需求，換一種資源分法', 'Use a different resource strategy'), text('選擇無切片、固定切片或 AI 動態切片，再開始實驗。', 'Choose no slicing, static slicing, or AI dynamic slicing, then start the experiment.')],
    3: [text('先建立調整前的真實基準', 'Establish a measured baseline'), runtimeObserved ? text('已觀測到情境流量，後續規劃可使用這份證據。', 'Scenario traffic is observed and ready for planning.') : text('等待 free5GC／UE-TUN 流量證據，不以動畫代替量測。', 'Waiting for free5GC/UE-TUN evidence; animation does not count as measurement.')],
    4: [strategy === 'ai' ? text('AI 分析、執行與驗證', 'AI analysis, action, and verification') : text('本輪策略執行摘要', 'Strategy run summary'), text('畫面只跟隨真實 Agent 與後端階段更新。', 'The UI advances only with real Agent and backend states.')],
    5: [text('本輪策略成功嗎？逐一檢查 SLA', 'Did the strategy work? Check every SLA'), text('比較調整前與本輪結果，不使用全網平均掩蓋失敗服務。', 'Compare baseline and outcome without hiding failures behind global averages.')],
  } as const
  return <div className="mb-3 rounded-xl border border-violet-100 bg-white px-4 py-3"><p className="text-[9px] font-black uppercase tracking-[0.18em] text-violet-600">STEP {String(step).padStart(2, '0')}</p><h1 className="mt-1 text-lg font-black text-slate-900">{copy[step][0]}</h1><p className="mt-1 text-xs leading-relaxed text-slate-500">{copy[step][1]}</p></div>
}

function BaselinePanel() {
  const { text } = useLocale()
  const { runtimePrime, metrics, slices, packetFlows, activeScenarios, orchestrationStage } = useAppStore()
  const measured = packetFlows.filter((flow) => flow.active && flow.plane !== 'control' && (flow.evidenceCount ?? 0) > 0)
  return <div className="space-y-3">
    <div className="rounded-xl border border-slate-200 bg-white p-4"><div className="flex items-center justify-between gap-3"><div className="flex items-center gap-3"><i className={`h-3 w-3 rounded-full ${runtimePrime?.observedBeforePlanning ? 'bg-emerald-500' : 'animate-pulse bg-amber-500'}`} /><div><b className="text-sm text-slate-800">{runtimePrime?.observedBeforePlanning ? text('基準流量已觀測', 'Baseline traffic observed') : text('建立基準流量中', 'Establishing baseline traffic')}</b><small className="block text-[10px] text-slate-500">{stageLabel(orchestrationStage, text)}</small></div></div><span className="font-mono text-xs font-bold text-slate-600">{measured.length} edges</span></div></div>
    <div className="grid gap-2 sm:grid-cols-2">{slices.map((slice) => <article key={slice.type} className="rounded-xl border border-slate-200 bg-white p-3"><div className="flex items-center justify-between"><b className="text-xs text-slate-800">{slice.type}</b><span className={`rounded-full px-2 py-1 text-[8px] font-bold ${slice.evidenceLevel === 'measured' ? 'bg-emerald-100 text-emerald-700' : 'bg-amber-100 text-amber-800'}`}>{slice.evidenceLevel || text('等待證據', 'pending')}</span></div><div className="mt-3 grid grid-cols-3 gap-2 text-center"><Metric label="Load" value={`${slice.load.toFixed(0)}%`} /><Metric label="Sessions" value={String(slice.sessions)} /><Metric label="Throughput" value={slice.throughputMbps === undefined ? '—' : `${slice.throughputMbps.toFixed(1)} Mbps`} /></div></article>)}</div>
    <div className="rounded-xl border border-blue-200 bg-blue-50 p-3 text-xs text-blue-900"><b>{text('本輪情境：', 'Round scenarios: ')}</b>{activeScenarios.map((scenario) => scenario.label).join('、') || text('等待送出', 'Awaiting submission')}<div className="mt-2 grid grid-cols-3 gap-2"><Metric label="PDU Sessions" value={String(metrics?.pduSessionCount ?? 0)} /><Metric label="GTP pkt/s" value={String(metrics?.gtpPacketsPerSec ?? 0)} /><Metric label="UPF CPU" value={`${(metrics?.upfCpuPercent ?? 0).toFixed(1)}%`} /></div></div>
  </div>
}

function NonAiSummary({ strategy }: { strategy: string }) {
  const { text } = useLocale()
  return <div className="rounded-xl border border-emerald-200 bg-emerald-50 p-5"><span className="text-2xl">✓</span><h2 className="mt-2 text-lg font-black text-emerald-900">{strategy === 'static' ? text('固定切片執行中／已完成', 'Static slicing running/complete') : text('共用資源策略執行中／已完成', 'Shared-capacity strategy running/complete')}</h2><p className="mt-2 text-sm leading-relaxed text-emerald-800">{text('此策略不會啟動 AI 推論；請在驗證完成後前往「比較成效」。', 'This strategy does not run AI reasoning. Open Outcomes after verification completes.')}</p></div>
}

function OutcomeReportPanel() {
  const { text } = useLocale()
  const { agentDecision, runtimeStatus } = useAppStore()
  if (!agentDecision?.decision) return null
  const modelLabel = decisionModelLabel(agentDecision, runtimeStatus)
  const configurationOnly = hasConfigurationOnlyAction(agentDecision.actions)
  return <section className="rounded-xl border border-blue-200 bg-blue-50 p-4 text-xs text-slate-700" aria-label={text('AI 本輪建議', 'AI recommendation for this round')}><div className="flex flex-wrap items-center justify-between gap-2"><h2 className="text-sm font-black text-blue-900">{text('AI 本輪建議', 'AI recommendation for this round')}</h2>{modelLabel && <span className="rounded border border-blue-200 bg-white px-2 py-1 text-[10px] font-bold text-blue-700">{modelLabel}</span>}</div><p className="mt-2 whitespace-pre-line break-words rounded-lg border border-blue-100 bg-white/80 px-3 py-2 leading-relaxed">{agentDecision.decision}</p>{configurationOnly && <p className="mt-2 rounded-lg border border-amber-200 bg-amber-50 px-3 py-2 font-semibold text-amber-800">{text('本輪是地端設定狀態分析：AI 建議已完成，但 Kubernetes/free5GC runtime 未設定或不可用，略過動作不代表已實際改動網路。', 'This round is a local configuration-state analysis: AI completed the recommendation, but Kubernetes/free5GC runtime is not configured or unavailable, so skipped actions do not mean the network was changed.')}</p>}</section>
}

function Metric({ label, value }: { label: string; value: string }) { return <div className="rounded-lg bg-slate-50 px-2 py-2"><small className="block text-[8px] uppercase text-slate-500">{label}</small><b className="mt-1 block truncate text-[10px] text-slate-800">{value}</b></div> }

function StatusChip({ label, ok, pending = false }: { label: string; ok: boolean; pending?: boolean }) { return <span className={`flex min-h-9 items-center gap-1.5 rounded-xl border px-2.5 ${pending ? 'border-amber-200 bg-amber-50 text-amber-800' : ok ? 'border-emerald-200 bg-emerald-50 text-emerald-700' : 'border-red-200 bg-red-50 text-red-700'}`}><i className={`h-2 w-2 rounded-full ${pending ? 'bg-amber-400' : ok ? 'bg-emerald-500' : 'bg-red-500'}`} />{label}</span> }

function EngineeringDrawer({ onClose, agentLog }: { onClose: () => void; agentLog: string[] }) {
  const { text } = useLocale()
  const { free5gcStatus, wsConnected, metrics, pods, orchestrationStage, runtimeStatus } = useAppStore()
  const aiDetail = runtimeStatus?.ai?.model || runtimeStatus?.ai?.provider || capabilityLabel(runtimeStatus?.ai)
  const k8sDetail = runtimeStatus?.kubernetes?.reason || runtimeStatus?.kubernetes?.detail || runtimeStatus?.kubernetes?.error || capabilityLabel(runtimeStatus?.kubernetes)
  const activePodGroups = pods.filter((group) => group.pods.length > 0).length
  return <div className="fixed inset-0 z-50 bg-slate-950/45" onMouseDown={(event) => { if (event.target === event.currentTarget) onClose() }}><aside className="ml-auto h-full w-full max-w-xl overflow-y-auto bg-white p-5 shadow-2xl" role="dialog" aria-modal="true" aria-label={text('工程資訊', 'Engineering information')}><div className="flex items-start justify-between gap-3"><div><p className="text-[10px] font-black uppercase tracking-[0.18em] text-blue-600">Engineering mode</p><h2 className="mt-1 text-xl font-black text-slate-900">{text('系統與核心網觀測', 'System and core-network observability')}</h2></div><button type="button" onClick={onClose} className="rounded-lg border border-slate-200 px-3 py-2 text-slate-600">×</button></div><div className="mt-5 grid grid-cols-2 gap-2"><Metric label="Runtime" value={runtimeTargetLabel(runtimeStatus)} /><Metric label="AI" value={aiDetail} /><Metric label="Kubernetes" value={k8sDetail} /><Metric label="free5GC" value={free5gcStatus?.connected ? 'Connected' : 'Offline'} /><Metric label="WebSocket" value={wsConnected ? 'Connected' : 'Offline'} /><Metric label="Stage" value={orchestrationStage || 'idle'} /><Metric label="Data source" value={metrics?.dataSource || 'unavailable'} /><Metric label="Pod groups" value={String(activePodGroups)} /><Metric label="Evidence" value={metrics?.evidenceLevel || 'unknown'} /></div><Free5gcWebuiLink /><div className="mt-5"><h3 className="text-sm font-black text-slate-800">Event / Agent log</h3><pre className="mt-2 max-h-[55vh] overflow-auto whitespace-pre-wrap rounded-xl bg-slate-950 p-3 text-[10px] leading-relaxed text-emerald-200">{agentLog.slice(-80).join('\n') || 'No events yet.'}</pre></div></aside></div>
}

function stageLabel(stage: string, text: (zh: string, en: string) => string) {
  const labels: Record<string, string> = { idle: text('等待設定', 'Awaiting setup'), runtime_priming: text('建立情境流量', 'Priming traffic'), traffic_observed: text('基準已觀測', 'Baseline observed'), traffic_rendered: text('流量已呈現', 'Traffic rendered'), planned: text('方案已產生', 'Plan ready'), action: text('套用策略', 'Applying strategy'), validation: text('驗證網路', 'Verifying network'), complete: text('本輪完成', 'Round complete'), blocked: text('執行受阻', 'Blocked') }
  return labels[stage] || stage || text('等待設定', 'Awaiting setup')
}
