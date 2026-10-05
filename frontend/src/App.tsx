import { useEffect, useState, type CSSProperties } from 'react'
import { getFree5gcStatus, getMetrics, getRuntimeStatus } from './services/api'
import { connectWebSocket } from './services/websocket'
import { useAppStore } from './store/appStore'
import type { SliceStrategy } from './store/appStore'
import { hasSelectedLocale, useLocale, type Locale } from './i18n'
import { LearningCenter } from './components/LearningCenter/LearningCenter'
import { LearningLab } from './components/LearningLab/LearningLab'
import { AUTH_REQUIRED_EVENT, hasAccessToken, setAccessToken } from './services/auth'
import { apiAuthRequired, runtimeProfile } from './services/runtimeConfig'
import { OnpremScenarioProvider } from './onprem/components/OnpremRuntime/ScenarioContext'
import { CityBootstrapGate } from './onprem/components/OnpremRuntime/CityBootstrapGate'
import { DailyNativeObservationPanel } from './onprem/components/OnpremRuntime/DailyNativeObservationPanel'

export default function App() {
  const { locale, setLocale } = useLocale()
  const [languageChosen, setLanguageChosen] = useState(hasSelectedLocale)
  const [authorized, setAuthorized] = useState(() => !apiAuthRequired() || hasAccessToken())
  const [learningOpen, setLearningOpen] = useState(false)
  const wsConnected = useAppStore((state) => state.wsConnected)
  const runtimeBusy = useAppStore((state) => state.runtimeBusy)
  const runtimeMode = useAppStore((state) => state.runtimeStatus?.mode)

  useEffect(() => {
    const requireAuthorization = () => setAuthorized(!apiAuthRequired())
    window.addEventListener(AUTH_REQUIRED_EVENT, requireAuthorization)
    return () => window.removeEventListener(AUTH_REQUIRED_EVENT, requireAuthorization)
  }, [])

  useEffect(() => {
    if (!languageChosen || !authorized) return
    let cleanup: (() => void) | undefined
    try {
      cleanup = connectWebSocket()
    } catch (error) {
      useAppStore.getState().appendAgentLog(`[WebSocket] connection start failed: ${String(error)}`)
    }
    return cleanup
  }, [languageChosen, authorized])

  useEffect(() => {
    if (!languageChosen || !authorized) return
    let stopped = false
    let failureCount = 0
    const store = useAppStore.getState()

    async function syncFree5gcStatus() {
      void getRuntimeStatus()
        .then((status) => {
          if (!stopped) store.setRuntimeStatus(status)
        })
        .catch(() => undefined)
      try {
        const [status, metrics] = await Promise.all([getFree5gcStatus(), getMetrics()])
        failureCount = 0
        if (!stopped) {
          store.setFree5gcStatus(status)
          store.setRuntimeBusy(false)
          if (status.connected !== false) {
            store.updateMetrics(metrics)
          }
        }
      } catch (err) {
        if (String(err).includes('SESSION_BUSY')) store.setRuntimeBusy(true)
        failureCount += 1
        if (!stopped && failureCount >= 3) {
          store.appendAgentLog(`[free5GC] status sync degraded after ${failureCount} attempts: ${String(err)}`)
        }
      }
    }

    syncFree5gcStatus()
    const timer = window.setInterval(syncFree5gcStatus, wsConnected ? 60000 : 15000)
    return () => {
      stopped = true
      window.clearInterval(timer)
    }
  }, [wsConnected, languageChosen, authorized])

  if (!languageChosen) {
    return <LanguageStart onChoose={(choice) => { setLocale(choice); setLanguageChosen(true) }} />
  }

  if (!authorized) {
    return <AccessGate locale={locale} onAuthorize={(token) => {
      const accepted = setAccessToken(token)
      if (accepted) setAuthorized(true)
      return accepted
    }} />
  }

  if (runtimeProfile() === 'onprem' || runtimeMode === 'onprem') {
    return <CityBootstrapGate locale={locale}><OnpremScenarioProvider><><LearningLab locale={locale} setLocale={setLocale} onOpenLearning={() => setLearningOpen(true)} runtimeBusy={runtimeBusy} /><DailyNativeObservationPanel locale={locale} /></></OnpremScenarioProvider>{learningOpen && <LearningCenter onClose={() => setLearningOpen(false)} />}</CityBootstrapGate>
  }

  return <>
    <LearningLab locale={locale} setLocale={setLocale} onOpenLearning={() => setLearningOpen(true)} runtimeBusy={runtimeBusy} />
    {learningOpen && <LearningCenter onClose={() => setLearningOpen(false)} />}
  </>
}

export function isAiWorkspaceEnabled(strategy: SliceStrategy, submittedStrategy: SliceStrategy | null): boolean {
  return (submittedStrategy ?? strategy) === 'ai'
}

export function workspaceHeightStyle(topologyCardHeight: number): CSSProperties {
  return {
    '--topology-card-height': topologyCardHeight > 0 ? `${Math.ceil(topologyCardHeight)}px` : 'auto',
  } as CSSProperties
}

function LanguageStart({ onChoose }: { onChoose: (locale: Locale) => void }) {
  return (
    <main className="flex min-h-screen items-center justify-center bg-gradient-to-br from-slate-950 via-blue-950 to-slate-900 p-6 text-white">
      <section className="w-full max-w-2xl rounded-2xl border border-blue-300/30 bg-white/10 p-8 text-center shadow-2xl backdrop-blur">
        <p className="text-sm font-bold uppercase tracking-[0.3em] text-blue-300">5GCityVerse</p>
        <h1 className="mt-3 text-3xl font-bold">選擇操作語言 · Choose your language</h1>
        <p className="mt-3 text-sm text-slate-300">語言將套用到本分頁的介面、Agent 說明與模擬報告。<br />The selected language applies to this tab’s UI, Agent explanations, and simulation report.</p>
        <div className="mt-8 grid gap-4 sm:grid-cols-2">
          <button type="button" onClick={() => onChoose('zh-TW')} className="rounded-xl border border-blue-300 bg-blue-600 px-6 py-5 text-lg font-bold hover:bg-blue-500">繁體中文<span className="mt-1 block text-xs font-normal text-white">開始 5G Core 城市模擬</span></button>
          <button type="button" onClick={() => onChoose('en')} className="rounded-xl border border-slate-400 bg-slate-800 px-6 py-5 text-lg font-bold hover:bg-slate-700">English<span className="mt-1 block text-xs font-normal text-slate-300">Start the 5G Core city simulation</span></button>
        </div>
      </section>
    </main>
  )
}

function AccessGate({ locale, onAuthorize }: { locale: Locale; onAuthorize: (token: string) => boolean }) {
  const [token, setToken] = useState('')
  const [error, setError] = useState(false)
  const zh = locale === 'zh-TW'
  return (
    <main className="flex min-h-screen items-center justify-center bg-slate-950 p-6 text-white">
      <form
        className="w-full max-w-md rounded-2xl border border-blue-300/30 bg-white/10 p-8 shadow-2xl"
        onSubmit={(event) => {
          event.preventDefault()
          const accepted = onAuthorize(token)
          setError(!accepted)
          if (accepted) setToken('')
        }}
      >
        <p className="text-sm font-bold uppercase tracking-[0.25em] text-blue-300">5GCityVerse</p>
        <h1 className="mt-3 text-2xl font-bold">{zh ? '輸入存取權杖' : 'Enter access token'}</h1>
        <p className="mt-2 text-sm text-slate-300">
          {zh ? '權杖只保留在此瀏覽器分頁，關閉分頁後即清除。' : 'The token stays only in this browser tab and is cleared when the tab closes.'}
        </p>
        <label className="mt-6 block text-sm font-bold" htmlFor="api-access-token">{zh ? '存取權杖' : 'Access token'}</label>
        <input
          id="api-access-token"
          type="password"
          autoComplete="current-password"
          value={token}
          onChange={(event) => { setToken(event.target.value); if (error) setError(false) }}
          aria-invalid={error}
          aria-describedby={error ? 'api-access-token-error' : undefined}
          className="mt-2 min-h-11 w-full rounded-lg border border-slate-400 bg-white px-3 text-slate-950"
        />
        {error && <p id="api-access-token-error" role="alert" className="mt-2 text-sm font-semibold text-red-300">
          {zh ? '請輸入有效的存取權杖；尚未送出任何網路請求。' : 'Enter a valid access token. No network request was sent.'}
        </p>}
        <button type="submit" className="mt-5 min-h-11 w-full rounded-lg bg-blue-600 px-4 font-bold hover:bg-blue-500">
          {zh ? '進入模擬平台' : 'Open simulator'}
        </button>
      </form>
    </main>
  )
}
