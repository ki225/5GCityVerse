import { createContext, useContext, useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import { activeBootstrapScenario, BootstrapRequestError, bootstrapFacts, readBootstrapObservation, requestBootstrapStatus, type BootstrapObservation, type BootstrapStage, type BootstrapStatus } from '../../services/city/onpremBootstrap';
const STAGES: BootstrapStage[] = ['core', 'gnb', 'ue'];
const POLL_INTERVAL_MS = 2000;
// Native reconciliation can require both opening and closing observation windows.
const REQUEST_TIMEOUT_MS = 15 * 60 * 1000;
const STALLED_STAGE_MS = 180000;
const NativeExecutionReady = createContext(false);
export const useNativeExecutionReady = () => useContext(NativeExecutionReady);
const ActiveBootstrapScenario = createContext<string | null>(null);
export const useActiveBootstrapScenario = () => useContext(ActiveBootstrapScenario);
export function retryableFailureStartedAt(status: BootstrapStatus, firstSeenAt: number | null, now: number): number | null {
    if (status.state !== 'failed' || !status.retryable)
        return null;
    const startedAt = firstSeenAt ?? now;
    return now - startedAt < STALLED_STAGE_MS ? startedAt : null;
}
function stageLabel(stage: BootstrapStage): string {
    const labels = {
        core: '5G 核心網路',
        gnb: 'gNB 基地台接入',
        ue: '市民 UE 註冊',
        bootstrap: '配置與註冊證據核對',
    };
    return labels[stage];
}
export function CityBootstrapGate({ children }: {
    children: ReactNode;
}) {
    const [status, setStatus] = useState<BootstrapStatus | null>(null);
    const [problem, setProblem] = useState('');
    const [checking, setChecking] = useState(true);
    const [submitting, setSubmitting] = useState(false);
    const [observation, setObservation] = useState<BootstrapObservation | null>(null);
    const [attempt, setAttempt] = useState(0);
    const [draftOpen, setDraftOpen] = useState(true);
    const [, setAdmissionNow] = useState(Date.now());
    const lastProgress = useRef({ key: '', at: Date.now() });
    // A change fence, not a trust root: server validates each commission.
    const previousScope = useRef<string | null>(null);
    const scopeChanged = useRef(false);
    const refresh = useCallback(() => {
        previousScope.current = null; scopeChanged.current = false; setObservation(null);
        setProblem('');
        setChecking(true);
        lastProgress.current = { key: '', at: Date.now() };
        setAttempt((current) => current + 1);
    }, []);
    useEffect(() => {
        let stopped = false;
        let pollTimer: ReturnType<typeof setTimeout> | undefined;
        let active: AbortController | undefined;
        let retryableFailureAt: number | null = null;
        function pollRetryableFailure(next: BootstrapStatus) {
            const startedAt = retryableFailureStartedAt(next, retryableFailureAt, Date.now());
            if (startedAt === null)
                return;
            retryableFailureAt = startedAt;
            pollTimer = setTimeout(poll, POLL_INTERVAL_MS);
        }
        async function poll() {
            const controller = new AbortController();
            active = controller;
            const requestTimer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
            try {
                const current = await readBootstrapObservation(controller.signal);
                const next = current.status;
                if (stopped)
                    return;
                if (!current.activeScenarioId && next.cityId && next.configRevision && next.configDigest && next.commissionDigest) {
                    const scope = JSON.stringify([next.cityId,next.configRevision,next.configDigest,next.commissionDigest]);
                    if (previousScope.current !== null && previousScope.current !== scope) scopeChanged.current = true;
                    previousScope.current = scope;
                }
                setObservation(scopeChanged.current ? null : current);
                setStatus(next);
                setChecking(false);
                setProblem(scopeChanged.current ? '城市／commission 範圍已變更，舊啟動資格已撤回；請重新查詢並核對草稿。' : '');
                if (next.state !== 'failed')
                    retryableFailureAt = null;
                if (next.state === 'starting') {
                    retryableFailureAt = null;
                    const key = `${next.state}:${next.stage}`;
                    if (key !== lastProgress.current.key)
                        lastProgress.current = { key, at: Date.now() };
                    const longRunning = Date.now() - lastProgress.current.at >= STALLED_STAGE_MS;
                    pollTimer = setTimeout(poll, longRunning ? 5000 : POLL_INTERVAL_MS);
                }
                else if (next.state === 'failed') {
                    pollRetryableFailure(next);
                }
                else {
                    pollTimer = setTimeout(poll, POLL_INTERVAL_MS);
                }
            }
            catch (error) {
                if (!stopped) {
                    setObservation(null);
                    setChecking(false);
                    setProblem(error instanceof BootstrapRequestError
                        ? error.message
                        : '無法連線至後端，或狀態查詢逾時。請確認後端運行，再重新查詢。');
                    if (error instanceof BootstrapRequestError && error.status) {
                        setStatus(error.status);
                        pollRetryableFailure(error.status);
                    }
                    else {
                        // A restart/timeout revokes execution immediately, but
                        // bounded read retries preserve the user's draft and session context.
                        retryableFailureAt = retryableFailureAt ?? Date.now();
                        if (Date.now() - retryableFailureAt < STALLED_STAGE_MS)
                            pollTimer = setTimeout(poll, POLL_INTERVAL_MS);
                    }
                }
            }
            finally {
                clearTimeout(requestTimer);
            }
        }
        void poll();
        return () => { stopped = true; active?.abort(); clearTimeout(pollTimer); };
    }, [attempt]);
    useEffect(() => {
        const timer = setInterval(() => setAdmissionNow(Date.now()), 1000);
        return () => clearInterval(timer);
    }, []);
    async function start() {
        if (submitting || !bootstrapFacts(observation).canResume || problem || checking)
            return;
        setSubmitting(true);
        setProblem('');
        try {
            // A progressing bootstrap may span many individually bounded native
            // operations. The independent GET poll continues to show progress.
            const next = await requestBootstrapStatus('POST');
            setStatus(next);
            refresh();
        }
        catch (error) {
            setProblem(error instanceof BootstrapRequestError
                ? error.message
                : '啟動請求未得到後端回應。請先重新查詢狀態，避免重複啟動。');
            if (error instanceof BootstrapRequestError && error.status)
                setStatus(error.status);
        }
        finally {
            setSubmitting(false);
        }
    }
    // The timer requests expiry renders; its previous tick is not the clock of
    // an asynchronous API response (and can lag after a background tab resumes).
    const facts = bootstrapFacts(observation);
    const infrastructureUnavailable = status?.scenarioAdmission?.reasonCode === 'infrastructure.not_configured';
    const executionReady = !checking && !problem && facts.canRequestScenario;
    const activeScenarioId = observation?.activeScenarioId ?? activeBootstrapScenario(status);
    if (executionReady || draftOpen || activeScenarioId)
        return <NativeExecutionReady.Provider value={executionReady}>
          {facts.networkReady && <section data-testid="city-registration-ready" className="city-network-notice">{facts.infraOnly ? '基礎設施已就緒；配置為零 UE，不能啟動情境流量。' : `全部 ${status?.registeredUes} 位 UE 已註冊，尚無 PDU／應用流量。情境與 AI 仍須各自通過准入。`}</section>}
          {activeScenarioId && <section data-testid="city-active-scenario" role="status" className="city-network-notice">目前情境持有網路資源。請在情境面板查看連線、流量及 AI 決策。</section>}
          {!executionReady && !activeScenarioId && <section data-testid="city-draft-only" className={`city-network-notice ${status?.state === 'starting' ? 'is-preparing' : ''}`}>
            <details><summary>{checking ? '正在確認啟動條件' : infrastructureUnavailable ? '城市基礎設施尚未配置，無法啟動情境' : status?.state === 'starting' ? '裝置連線與流量狀態 · 詳見情境面板' : status?.state === 'failed' ? '接入需要處理 · 請查看情境進度' : '正在確認情境啟動條件'}</summary>
              <div className="city-network-notice-detail"><p>需求草稿已保留，可以繼續編輯地圖。</p>
                {!checking && <p>{infrastructureUnavailable ? '城市資源供應能力或目錄尚未配置，請由系統管理者完成設定。需求草稿仍可編輯。' : problem || status?.error?.detail || status?.message || facts.reason}</p>}
                <button type="button" onClick={refresh}>重新查詢網路狀態</button>
                <button type="button" onClick={() => setDraftOpen(false)}>查看網路初始化狀態</button>
              </div>
            </details>
          </section>}
          <ActiveBootstrapScenario.Provider value={activeScenarioId}>{children}</ActiveBootstrapScenario.Provider>
        </NativeExecutionReady.Provider>;
    const currentIndex = status?.stage ? STAGES.indexOf(status.stage) : -1;
    const failed = status?.state === 'failed';
    const absent = status?.state === 'absent';
    const starting = status?.state === 'starting' && !problem;
    const detail = status?.error?.detail || status?.message;
    return <main className="relative flex min-h-screen items-center justify-center overflow-hidden bg-slate-950 px-4 py-10 text-white">
    <div aria-hidden="true" className="absolute inset-0 bg-[radial-gradient(circle_at_50%_35%,rgba(14,165,233,.22),transparent_45%)]"/>
    <section aria-labelledby="city-bootstrap-title" className="relative w-full max-w-3xl rounded-3xl border border-primary-400/30 bg-slate-900/90 p-6 shadow-[0_30px_100px_rgba(0,0,0,.45)] sm:p-10">
      <p className="text-xs font-bold uppercase tracking-[.28em] text-primary-300">5GCityVerse / On-prem</p>
      <h1 id="city-bootstrap-title" className="mt-3 text-3xl font-bold sm:text-4xl">{'啟動你的 5G 城市'}</h1>
      <p className="mt-3 text-sm leading-6 text-slate-300">{checking && !problem ? ('正在確認城市狀態…') : failed || problem ? ('城市尚未就緒；請依下方資訊處理後重試。') : absent ? ('目前尚未建立城市資源。按下按鈕後才會開始建置。') : ('資源正在建立；此畫面會依後端實際狀態更新。')}</p>

      <div className="relative mt-8 rounded-2xl border border-primary-400/20 bg-slate-950/70 px-6 pb-3 pt-8" aria-hidden="true">
        <svg viewBox="0 0 640 150" className="h-32 w-full text-primary-400" fill="none">
          <path d="M0 134H640M62 134V76h40v58M112 134V47h39v87M162 134V89h47v45M220 134V61h52v73M282 134V29h43v105M337 134V74h45v60M395 134V42h50v92M457 134V83h47v51M518 134V58h48v76M579 134V96h36v38" stroke="currentColor" strokeOpacity=".58" strokeWidth="3"/>
          <path d="M60 113C180 24 259 78 322 24s154 18 262 79" stroke="currentColor" strokeOpacity=".6" strokeDasharray="8 8" strokeWidth="2"/>
          {[130, 320, 510].map((x) => <circle key={x} cx={x} cy={x === 320 ? 26 : 79} r="7" fill="currentColor" className={starting ? 'motion-safe:animate-pulse' : ''}/>)}
        </svg>
      </div>

      <ol className="mt-7 grid gap-3 sm:grid-cols-3" aria-label={'城市初始化階段'}>
        {STAGES.map((stage, index) => {
            const active = starting && index === currentIndex;
            const complete = starting && currentIndex > index;
            const stageFailed = failed && stage === status?.stage;
            return <li key={stage} className={`rounded-xl border px-4 py-3 text-sm ${stageFailed ? 'border-red-400/60 bg-red-950/40' : active ? 'border-primary-300 bg-primary-900/40' : complete ? 'border-emerald-500/40 bg-emerald-950/30' : 'border-slate-700 bg-slate-800/60'}`}>
            <span className="block text-xs text-slate-400">{String(index + 1).padStart(2, '0')}</span>
            <span className="mt-1 block font-semibold">{stageLabel(stage)}</span>
            <span className="mt-1 block text-xs text-slate-300">{stageFailed ? ('失敗') : active ? ('進行中') : complete ? ('已完成') : ('待處理')}</span>
          </li>;
        })}
      </ol>

      {(problem || failed) && <div role="alert" className="mt-6 rounded-xl border border-red-400/50 bg-red-950/50 p-4 text-sm text-red-100">
        <p className="font-bold">{'無法完成城市啟動'}</p>
        <p className="mt-1 break-words">{problem || detail || ('後端未提供失敗原因。')}</p>
        {status?.stage && <p className="mt-2">{'失敗階段：'}{stageLabel(status.stage)}</p>}
        {failed && !status?.retryable && <p className="mt-2">{'此錯誤無法在網頁上重試。請交由系統管理者依上述原因完成網路資源設定或修復，再重新查詢狀態。'}</p>}
      </div>}

      {starting && <p role="status" className="mt-5 text-sm text-primary-200">{detail || ('等待後端回報進度…')}</p>}
      <div className="mt-6 flex flex-wrap gap-3">
        <button type="button" onClick={() => setDraftOpen(true)} className="min-h-11 rounded-xl border border-slate-400 px-6 py-3 font-bold text-white hover:bg-slate-800">先編輯城市需求</button>
        {facts.canResume && !problem && <button type="button" onClick={() => void start()} disabled={submitting || checking} className="rounded-xl bg-primary-500 px-6 py-3 font-bold text-slate-950 hover:bg-primary-400 disabled:opacity-50">{submitting ? '送出啟動請求…' : '由伺服器核對並繼續註冊'}</button>}
        {(problem || failed) && <button type="button" onClick={refresh} className="rounded-xl border border-primary-300 px-6 py-3 font-bold text-primary-100 hover:bg-primary-900/40">{'重新查詢狀態'}</button>}
      </div>
    </section>
  </main>;
}
