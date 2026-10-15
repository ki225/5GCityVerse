import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import type { Locale } from '../../../i18n'
import { BootstrapRequestError, operatorZeroResidentViewAllowed, requestBootstrapStatus, type BootstrapStage, type BootstrapStatus } from '../../services/onpremBootstrap'

const STAGES: BootstrapStage[] = ['core', 'gnb', 'ue', 'pdu']
const POLL_INTERVAL_MS = 2000
const REQUEST_TIMEOUT_MS = 10000
const STALLED_STAGE_MS = 180000

export function retryableFailureStartedAt(status: BootstrapStatus, firstSeenAt: number | null, now: number): number | null {
  if (status.state !== 'failed' || !status.retryable) return null
  const startedAt = firstSeenAt ?? now
  return now - startedAt < STALLED_STAGE_MS ? startedAt : null
}

function stageLabel(stage: BootstrapStage, zh: boolean): string {
  const labels = {
    core: zh ? '5G 核心網路' : '5G Core network',
    gnb: zh ? 'gNB 基地台接入' : 'gNB connection',
    ue: zh ? '市民 UE 註冊' : 'Citizen UE registration',
    pdu: zh ? 'PDU 與連通性驗證' : 'PDU & connectivity verification',
  }
  return labels[stage]
}

export function CityBootstrapGate({ locale, children }: { locale: Locale; children: ReactNode }) {
  const zh = locale === 'zh-TW'
  const [status, setStatus] = useState<BootstrapStatus | null>(null)
  const [problem, setProblem] = useState('')
  const [unreachable, setUnreachable] = useState(false)
  const [checking, setChecking] = useState(true)
  const [submitting, setSubmitting] = useState(false)
  const [operatorCalibrationView, setOperatorCalibrationView] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const lastProgress = useRef({ key: '', at: Date.now() })

  const refresh = useCallback(() => {
    setProblem('')
    setUnreachable(false)
    setChecking(true)
    lastProgress.current = { key: '', at: Date.now() }
    setAttempt((current) => current + 1)
  }, [])

  useEffect(() => {
    let stopped = false
    let pollTimer: ReturnType<typeof setTimeout> | undefined
    let active: AbortController | undefined
    let retryableFailureAt: number | null = null

    function pollRetryableFailure(next: BootstrapStatus) {
      const startedAt = retryableFailureStartedAt(next, retryableFailureAt, Date.now())
      if (startedAt === null) return
      retryableFailureAt = startedAt
      pollTimer = setTimeout(poll, POLL_INTERVAL_MS)
    }

    async function poll() {
      const controller = new AbortController()
      active = controller
      const requestTimer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS)
      try {
        const next = await requestBootstrapStatus('GET', controller.signal)
        if (stopped) return
        setStatus(next)
        setOperatorCalibrationView(false)
        const mode = typeof window === 'undefined' ? null
          : window.location.search === '?operator-calibration=1' ? 'calibration'
          : window.location.search === '?operator-ai100=1' ? 'ai100' : null
        if (mode) {
          const allowed = await operatorZeroResidentViewAllowed(next, mode, controller.signal)
          if (stopped) return
          setOperatorCalibrationView(allowed)
        }
        setUnreachable(false)
        setChecking(false)
        setProblem('')
        if (next.state === 'starting') {
          retryableFailureAt = null
          const key = `${next.state}:${next.stage}`
          if (key !== lastProgress.current.key) lastProgress.current = { key, at: Date.now() }
          if (Date.now() - lastProgress.current.at >= STALLED_STAGE_MS) {
            setProblem(zh ? `${next.stage ? stageLabel(next.stage, true) : '初始化'} 已超過三分鐘沒有階段進展。請檢查後端狀態，再重新查詢。` : `${next.stage ? stageLabel(next.stage, false) : 'Initialization'} has not advanced for three minutes. Check the backend and retry status.`)
            return
          }
          pollTimer = setTimeout(poll, POLL_INTERVAL_MS)
        } else if (next.state === 'failed') {
          pollRetryableFailure(next)
        }
      } catch (error) {
        if (!stopped) {
          setChecking(false)
          setProblem(error instanceof BootstrapRequestError
            ? error.message
            : zh ? '無法連線至後端，或狀態查詢逾時。請確認後端運行，再重新查詢。' : 'The backend is unreachable or the status check timed out. Check the backend, then retry.')
          setUnreachable(!(error instanceof BootstrapRequestError && error.status))
          if (error instanceof BootstrapRequestError && error.status) {
            setStatus(error.status)
            pollRetryableFailure(error.status)
          }
        }
      } finally {
        clearTimeout(requestTimer)
      }
    }
    void poll()
    return () => { stopped = true; active?.abort(); clearTimeout(pollTimer) }
  }, [attempt, zh])

  async function start() {
    if (submitting) return
    setSubmitting(true)
    setProblem('')
    setUnreachable(false)
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS)
    try {
      const next = await requestBootstrapStatus('POST', controller.signal)
      setStatus(next)
      refresh()
    } catch (error) {
      setProblem(error instanceof BootstrapRequestError
        ? error.message
        : zh ? '啟動請求未得到後端回應。請先重新查詢狀態，避免重複啟動。' : 'The backend did not acknowledge the start request. Check status before trying again.')
      setUnreachable(!(error instanceof BootstrapRequestError && error.status))
      if (error instanceof BootstrapRequestError && error.status) setStatus(error.status)
    } finally { clearTimeout(timer); setSubmitting(false) }
  }

  if ((status?.state === 'ready' || operatorCalibrationView) && !problem) return <>{children}</>

  const currentIndex = status?.stage ? STAGES.indexOf(status.stage) : -1
  const failed = status?.state === 'failed'
  const absent = status?.state === 'absent'
  const starting = status?.state === 'starting' && !problem
  const detail = status?.error?.detail || status?.message

  return <main className="relative flex min-h-screen items-center justify-center overflow-hidden bg-slate-950 px-4 py-10 text-white">
    <div aria-hidden="true" className="absolute inset-0 bg-[radial-gradient(circle_at_50%_35%,rgba(14,165,233,.22),transparent_45%)]" />
    <section aria-labelledby="city-bootstrap-title" className="relative w-full max-w-3xl rounded-3xl border border-cyan-400/30 bg-slate-900/90 p-6 shadow-[0_30px_100px_rgba(0,0,0,.45)] sm:p-10">
      <p className="text-xs font-bold uppercase tracking-[.28em] text-cyan-300">5GCityVerse / On-prem</p>
      <h1 id="city-bootstrap-title" className="mt-3 text-3xl font-bold sm:text-4xl">{zh ? '啟動你的 5G 城市' : 'Bring your 5G city online'}</h1>
      <p className="mt-3 text-sm leading-6 text-slate-300">{checking && !problem ? (zh ? '正在確認城市狀態…' : 'Checking city status...') : failed || problem ? (zh ? '城市尚未就緒；請依下方資訊處理後重試。' : 'The city is not ready. Review the issue below before retrying.') : absent ? (zh ? '目前尚未建立城市資源。按下按鈕後才會開始建置。' : 'City resources are not yet present. Nothing starts until you choose to begin.') : (zh ? '資源正在建立；此畫面會依後端實際狀態更新。' : 'Resources are being created. Progress follows the actual backend state.')}</p>

      <div className="relative mt-8 rounded-2xl border border-cyan-400/20 bg-slate-950/70 px-6 pb-3 pt-8" aria-hidden="true">
        <svg viewBox="0 0 640 150" className="h-32 w-full text-cyan-400" fill="none">
          <path d="M0 134H640M62 134V76h40v58M112 134V47h39v87M162 134V89h47v45M220 134V61h52v73M282 134V29h43v105M337 134V74h45v60M395 134V42h50v92M457 134V83h47v51M518 134V58h48v76M579 134V96h36v38" stroke="currentColor" strokeOpacity=".58" strokeWidth="3" />
          <path d="M60 113C180 24 259 78 322 24s154 18 262 79" stroke="currentColor" strokeOpacity=".6" strokeDasharray="8 8" strokeWidth="2" />
          {[130, 320, 510].map((x) => <circle key={x} cx={x} cy={x === 320 ? 26 : 79} r="7" fill="currentColor" className={starting ? 'motion-safe:animate-pulse' : ''} />)}
        </svg>
      </div>

      <ol className="mt-7 grid gap-3 sm:grid-cols-4" aria-label={zh ? '城市初始化階段' : 'City initialization stages'}>
        {STAGES.map((stage, index) => {
          const active = starting && index === currentIndex
          const complete = starting && currentIndex > index
          const stageFailed = failed && stage === status?.stage
          return <li key={stage} className={`rounded-xl border px-4 py-3 text-sm ${stageFailed ? 'border-red-400/60 bg-red-950/40' : active ? 'border-cyan-300 bg-cyan-900/40' : complete ? 'border-emerald-500/40 bg-emerald-950/30' : 'border-slate-700 bg-slate-800/60'}`}>
            <span className="block text-xs text-slate-400">{String(index + 1).padStart(2, '0')}</span>
            <span className="mt-1 block font-semibold">{stageLabel(stage, zh)}</span>
            <span className="mt-1 block text-xs text-slate-300">{stageFailed ? (zh ? '失敗' : 'Failed') : active ? (zh ? '進行中' : 'In progress') : complete ? (zh ? '已完成' : 'Complete') : (zh ? '待處理' : 'Pending')}</span>
          </li>
        })}
      </ol>

      {(problem || failed) && <div role="alert" className="mt-6 rounded-xl border border-red-400/50 bg-red-950/50 p-4 text-sm text-red-100">
        <p className="font-bold">{zh ? '無法完成城市啟動' : 'City startup needs attention'}</p>
        <p className="mt-1 break-words">{problem || detail || (zh ? '後端未提供失敗原因。' : 'The backend did not provide a failure reason.')}</p>
        {status?.stage && <p className="mt-2">{zh ? '失敗階段：' : 'Stage: '}{stageLabel(status.stage, zh)}</p>}
        {failed && !status?.retryable && <p className="mt-2">{zh ? '此錯誤無法在網頁上重試。請交由系統管理者依上述原因完成網路資源設定或修復，再重新查詢狀態。' : 'This failure cannot be retried from the page. Ask an operator to configure or repair the network resources described above, then check status again.'}</p>}
      </div>}

      {starting && <p role="status" className="mt-5 text-sm text-cyan-200">{detail || (zh ? '等待後端回報進度…' : 'Waiting for backend progress...')}</p>}
      <div className="mt-6 flex flex-wrap gap-3">
        {absent && !problem && <button type="button" onClick={() => void start()} disabled={submitting || checking} className="rounded-xl bg-cyan-500 px-6 py-3 font-bold text-slate-950 hover:bg-cyan-400 disabled:opacity-50">{submitting ? (zh ? '送出啟動請求…' : 'Sending start request...') : (zh ? '啟動城市' : 'Start city')}</button>}
        {(problem || failed) && <button type="button" onClick={refresh} className="rounded-xl border border-cyan-300 px-6 py-3 font-bold text-cyan-100 hover:bg-cyan-900/40">{zh ? '重新查詢狀態' : 'Check status again'}</button>}
        {failed && status?.retryable && !unreachable && <button type="button" onClick={() => void start()} disabled={submitting} className="rounded-xl bg-cyan-500 px-6 py-3 font-bold text-slate-950 hover:bg-cyan-400 disabled:opacity-50">{zh ? '重試啟動' : 'Retry startup'}</button>}
      </div>
    </section>
  </main>
}
