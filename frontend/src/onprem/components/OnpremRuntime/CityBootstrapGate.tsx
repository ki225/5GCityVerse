import { createContext, useContext, useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import { activeBootstrapScenario, BootstrapRequestError, bootstrapFacts, readBootstrapObservation, requestBootstrapStatus, resumableUeIds, scenarioHoldsResources, type BootstrapObservation, type BootstrapStage, type BootstrapStatus } from '../../services/city/onpremBootstrap';
import { FloatingDetails } from '../../../city-map/components/CityMotion'
import { statusMeta, type NetworkStatus } from '../../../theme/status'
import { StatusBadge, StatusDot } from '../../../theme/StatusBadge'
import { bootstrapReason, terms } from '../../../i18n/terms'

const BootstrapReason = createContext('')
export const useBootstrapReason = () => useContext(BootstrapReason)
const BootstrapControl = createContext<(roundInUse: boolean) => ReactNode>(() => null)
export const CityBootstrapBadge = ({ roundInUse = false }: { roundInUse?: boolean }) => useContext(BootstrapControl)(roundInUse)
const bootstrapStates: Record<BootstrapStatus['state'], NetworkStatus> = {
    absent:'idle', starting:'deploying', pending:'deploying', partial:'deploying',
    ready:'running', failed:'error', blocked:'error', unknown:'unknown',
}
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
        ue: 'UE 註冊',
        bootstrap: '啟動檢查',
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
    // Kept apart from `problem`, which the next status poll clears.
    const [notice, setNotice] = useState('');
    const [observation, setObservation] = useState<BootstrapObservation | null>(null);
    const [attempt, setAttempt] = useState(0);
    const [, setAdmissionNow] = useState(Date.now());
    const lastProgress = useRef({ key: '', at: Date.now() });
    // A change fence, not a trust root: server validates each commission.
    const previousScope = useRef<string | null>(null);
    const scopeChanged = useRef(false);
    const refresh = useCallback(() => {
        previousScope.current = null; scopeChanged.current = false; setObservation(null);
        setProblem('');
        setNotice('');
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
                setProblem(scopeChanged.current ? '城市設定已變更' : '');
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
                    console.warn('bootstrap-status', error);
                    setProblem('無法取得網路狀態');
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
        if (submitting || !observation || !bootstrapFacts(observation).canResume || observation.activeScenarioId || problem || checking)
            return;
        setSubmitting(true);
        setProblem('');
        setNotice('');
        try {
            // Without a configured scenario runtime no scenario can be running.
            if (observation.status.scenarioAdmission?.configured === true && await scenarioHoldsResources()) {
                setNotice('情境尚未結束，請先停止情境再繼續註冊');
                return;
            }
            // A progressing bootstrap may span many individually bounded native
            // operations. The independent GET poll continues to show progress.
            const next = await requestBootstrapStatus('POST', undefined, resumableUeIds(observation.status));
            setStatus(next);
            refresh();
        }
        catch (error) {
            console.warn('bootstrap-start', error);
            setProblem(terms.failed);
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
    useEffect(() => {
        if (!checking && !facts.networkReady) console.info('bootstrap', facts.reason);
    }, [checking, facts.networkReady, facts.reason]);
    const infrastructureUnavailable = status?.scenarioAdmission?.reasonCode === 'infrastructure.not_configured';
    const executionReady = !checking && !problem && facts.canRequestScenario;
    const activeScenarioId = observation?.activeScenarioId ?? activeBootstrapScenario(status);
    const observed = !problem && !checking && observation !== null;
    const network: NetworkStatus = problem ? 'error' : !observed ? 'unknown'
        : activeScenarioId ? 'running' : infrastructureUnavailable ? 'idle'
        : facts.networkReady ? 'running' : status?.state === 'ready' ? 'unknown'
        : bootstrapStates[status?.state ?? 'unknown'];
    const label = observed && activeScenarioId ? '情境運行中'
        : observed && facts.networkReady && !facts.infraOnly ? `${status?.registeredUes} UE 已註冊`
        : `網路：${statusMeta[network].label}`;
    const residuals = observed && observation.status.infrastructureReady && !facts.infraOnly
        ? observation.status.residualPduSessions : undefined;
    const ambiguous = residuals !== undefined && Array.isArray(observation?.status.perUe)
        ? observation.status.perUe.filter(r => r?.residualPduSessionsUnknown === true && typeof r.ueId === 'string').map(r => r.ueId) : [];
    const establishing = residuals && Array.isArray(observation?.status.perUe)
        ? observation.status.perUe.filter(r => typeof r?.pendingPduSessionId === 'string' && /^\d+$/.test(r.pendingPduSessionId)) : [];
    const releasing = residuals !== undefined && Array.isArray(observation?.status.perUe)
        ? observation.status.perUe.filter(r => typeof r?.releasingPduSessionId === 'string' && /^\d+$/.test(r.releasingPduSessionId)) : [];
    const warning = residuals === null ? '殘留未知' : residuals?.length
        ? `疑似殘留 ${residuals.length}${ambiguous.length ? ' · 部分未知' : ''}` : '';
    const currentIndex = status?.stage ? STAGES.indexOf(status.stage) : -1;
    // Counts are shown only from an observation that passed bootstrapFacts.
    const census = observed && !activeScenarioId && (facts.canResume || facts.reason === 'bootstrap-incomplete') ? observation.status : null;
    const reason = problem || (infrastructureUnavailable ? '缺少網路設定'
        : census?.infrastructureReady === false ? '基礎網路未就緒' : bootstrapReason(facts.reason));
    // Local policy: a settled registration-only gap names no active stage, but infrastructure readiness is still known.
    const onlyRegistrationLeft = census?.infrastructureReady === true && census.state !== 'starting'
        && census.mode === 'registration-only' && census.registrationStage === 'incomplete';
    const ueState: NetworkStatus = census?.failedUes ? 'error' : census?.unknownUes || census?.pendingUes ? 'unknown' : 'idle';
    const expected = census?.expectedUes ?? 0;
    const incomplete = expected > 0 && (census?.registeredUes ?? 0) < expected;
    const targets = census ? resumableUeIds(census) : [];
    const unknown = census?.perUe?.filter(r => r.state === 'unknown').length ?? 0;
    // With infrastructure ready and only pending UEs left, a click has nothing valid to send.
    const canClick = facts.canResume && !activeScenarioId
        && !(census?.infrastructureReady === true && !targets.length && (census.pendingUes ?? 0) > 0);
    const hint = !incomplete || !canClick ? ''
        : targets.length
            ? `「繼續註冊」會重試 ${targets.length} 個 UE${unknown ? `，其中 ${unknown} 個註冊狀態未知` : ''}。`
            : '「繼續註冊」會先恢復基礎網路，完成後再按一次註冊 UE。';
    // Registration-only observations do not know about the live round. Keep their census and warnings.
    const control = (roundInUse: boolean) => <FloatingDetails className="city-bootstrap-control" summary={<StatusBadge
        status={residuals?.length ? 'error' : residuals === null ? 'unknown' : network}
        label={warning ? `${label} · ${warning}` : label}/>}>
      <div className="city-bootstrap-detail">
        <ol aria-label="啟動階段">
          {STAGES.map((stage, index) => {
              const active = currentIndex === index;
              const state: NetworkStatus = onlyRegistrationLeft ? stage === 'ue' ? ueState : 'running'
                  : !observed || activeScenarioId || network === 'unknown' ? 'unknown'
                  : facts.networkReady ? stage === 'ue' && facts.infraOnly ? 'idle' : 'running'
                  : status?.state === 'absent' ? 'idle'
                  : currentIndex < 0 ? 'unknown'
                  : active ? network : index < currentIndex ? 'running' : 'idle';
              return <li key={stage}><StatusDot status={state}/><span>{stageLabel(stage)}</span></li>;
          })}
        </ol>
        <p role="status">{roundInUse || (activeScenarioId && observed) ? '情境使用中' : checking ? terms.loading : reason}</p>
        {roundInUse && problem && <p role="alert">{problem}</p>}
        {ambiguous.length ? <p role="status">{ambiguous.join('、')} 的註冊紀錄缺少 Session ID，無法判定哪些連線殘留。</p>
          : residuals === null && <p role="status">無法核對 SMF 與 UE 的連線紀錄，殘留狀態未知。</p>}
        {!!establishing.length && <p role="status">
          {establishing.map(r => `${r.ueId} · Session ${r.pendingPduSessionId}`).join('、')} 的 PDU Session 建立中，連線紀錄尚未寫入，待核對。
        </p>}
        {!!releasing.length && <p role="status">
          {releasing.map(r => `${r.ueId} · Session ${r.releasingPduSessionId}`).join('、')} 的舊 UE 正在替換，PDU Session 釋放中，等待釋放確認。
        </p>}
        {!!residuals?.length && <p role="alert" className="max-h-32 overflow-auto text-amber-900">
          SMF 有 {residuals.length} 條 PDU Session 未對應目前的 UE 連線紀錄，疑似殘留。
          {residuals.map(r => <span className="block" key={`${r.ueId}:${r.pduSessionId}`}>{r.ueId} · Session {r.pduSessionId}</span>)}
        </p>}
        {incomplete && <p>已註冊 {census?.registeredUes ?? 0} / {expected} UE</p>}
        {hint && !roundInUse && <p>{hint}</p>}
        {notice && <p role="alert">{notice}</p>}
        <div className="flex flex-wrap gap-2">
          <button type="button" onClick={refresh} disabled={checking}>{terms.refresh}</button>
          {canClick && !roundInUse && !problem && <button type="button" onClick={()=>void start()} disabled={submitting || checking}>
            {submitting ? '送出中' : '繼續註冊'}
          </button>}
        </div>
      </div>
    </FloatingDetails>;
    return <NativeExecutionReady.Provider value={executionReady}>
      <ActiveBootstrapScenario.Provider value={activeScenarioId}>
        <BootstrapControl.Provider value={control}><BootstrapReason.Provider value={facts.reason}>{children}</BootstrapReason.Provider></BootstrapControl.Provider>
      </ActiveBootstrapScenario.Provider>
    </NativeExecutionReady.Provider>;
}
