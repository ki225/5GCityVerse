import { createContext, useContext, useCallback, useEffect, useRef, useState, type ReactNode } from 'react';
import { scheduleAfter } from '../../../services/pollingPolicy'
import { activeBootstrapScenario, BootstrapRequestError, bootstrapFacts, readBootstrapObservation, requestBootstrapStatus, type BootstrapObservation, type BootstrapStage, type BootstrapStatus } from '../../services/city/onpremBootstrap';
import { FloatingDetails } from '../../../city-map/components/CityMotion'
import { statusMeta, type NetworkStatus } from '../../../theme/status'
import { StatusBadge, StatusDot } from '../../../theme/StatusBadge'
import { bootstrapReason, terms } from '../../../i18n/terms'

const BootstrapReason = createContext('')
export const useBootstrapReason = () => useContext(BootstrapReason)
const BootstrapControl = createContext<ReactNode>(null)
export const CityBootstrapBadge = () => useContext(BootstrapControl)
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
        setChecking(true);
        lastProgress.current = { key: '', at: Date.now() };
        setAttempt((current) => current + 1);
    }, []);
    useEffect(() => {
        let stopped = false;
        let cancelPoll: (() => void) | undefined;
        const later = (ms: number, idleMs = ms) => { cancelPoll?.(); cancelPoll = scheduleAfter(() => void poll(), ms, idleMs); };
        let active: AbortController | undefined;
        let retryableFailureAt: number | null = null;
        function pollRetryableFailure(next: BootstrapStatus) {
            const startedAt = retryableFailureStartedAt(next, retryableFailureAt, Date.now());
            if (startedAt === null)
                return;
            retryableFailureAt = startedAt;
            later(POLL_INTERVAL_MS);
        }
        async function poll() {
            const controller = new AbortController();
            active = controller;
            const requestTimer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
            try {
                const current = await readBootstrapObservation(controller.signal, 30000);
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
                    later(longRunning ? 5000 : POLL_INTERVAL_MS);
                }
                else if (next.state === 'failed') {
                    pollRetryableFailure(next);
                }
                else {
                    // A ready city only needs a slow keep-alive check; every other state still polls quickly.
                    if (next.state === 'ready') later(5000, 15000);
                    else later(POLL_INTERVAL_MS);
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
                            later(POLL_INTERVAL_MS);
                    }
                }
            }
            finally {
                clearTimeout(requestTimer);
            }
        }
        void poll();
        return () => { stopped = true; active?.abort(); cancelPoll?.(); };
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
    const currentIndex = status?.stage ? STAGES.indexOf(status.stage) : -1;
    const reason = problem || (infrastructureUnavailable ? '缺少網路設定' : bootstrapReason(facts.reason));
    const control = <FloatingDetails className="city-bootstrap-control" summary={<StatusBadge status={network} label={label}/>}>
      <div className="city-bootstrap-detail">
        <ol aria-label="啟動階段">
          {STAGES.map((stage, index) => {
              const active = currentIndex === index;
              const state: NetworkStatus = !observed || activeScenarioId || network === 'unknown' ? 'unknown'
                  : facts.networkReady ? stage === 'ue' && facts.infraOnly ? 'idle' : 'running'
                  : status?.state === 'absent' ? 'idle'
                  : currentIndex < 0 ? 'unknown'
                  : active ? network : index < currentIndex ? 'running' : 'idle';
              return <li key={stage}><StatusDot status={state}/><span>{stageLabel(stage)}</span></li>;
          })}
        </ol>
        <p role="status">{checking ? terms.loading : activeScenarioId && observed ? '情境使用中' : reason}</p>
        <div className="flex flex-wrap gap-2">
          <button type="button" onClick={refresh} disabled={checking}>{terms.refresh}</button>
          {facts.canResume && !problem && <button type="button" onClick={()=>void start()} disabled={submitting || checking}>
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
