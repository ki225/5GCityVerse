import { useEffect, useRef } from 'react';
import { adaptivePoll } from './services/pollingPolicy';
import { ObservabilityWorkspace, TopNavigation, useAppRoute } from './observability/Workspace';
import { getFree5gcStatus, getMetrics, getRuntimeStatus } from './services/api';
import { connectWebSocket } from './services/websocket';
import { useAppStore } from './store/appStore';
import { LearningLab } from './components/LearningLab/LearningLab';
import { OnpremScenarioProvider } from './onprem/components/OnpremRuntime/ScenarioContext';
import { CityBootstrapGate } from './onprem/components/OnpremRuntime/CityBootstrapGate';
import { CityDemandProvider } from './city-map/context/CityDemandContext';
import { FormalIntentProvider } from './city-map/context/FormalIntentContext';
function City() {
    const wsConnected = useAppStore((state) => state.wsConnected);
    useEffect(() => {
        let cleanup: (() => void) | undefined;
        try {
            cleanup = connectWebSocket();
        }
        catch (error) {
            useAppStore.getState().appendAgentLog(`[WebSocket] connection start failed: ${String(error)}`);
        }
        return cleanup;
    }, []);
    useEffect(() => {
        let stopped = false;
        let failureCount = 0;
        const store = useAppStore.getState();
        async function syncFree5gcStatus() {
            void getRuntimeStatus()
                .then((status) => {
                if (!stopped)
                    store.setRuntimeStatus(status);
            })
                .catch(() => undefined);
            try {
                const [status, metrics] = await Promise.all([
                    getFree5gcStatus({ includeDaily: false }), getMetrics(),
                ]);
                failureCount = 0;
                if (!stopped) {
                    store.setFree5gcStatus(status);
                    store.setRuntimeBusy(false);
                    if (status.connected !== false) {
                        store.updateMetrics(metrics);
                    }
                }
            }
            catch (err) {
                if (String(err).includes('SESSION_BUSY'))
                    store.setRuntimeBusy(true);
                failureCount += 1;
                if (!stopped && failureCount >= 3) {
                    store.appendAgentLog(`[free5GC] status sync degraded after ${failureCount} attempts: ${String(err)}`);
                }
            }
        }
        const stopPolling = adaptivePoll(syncFree5gcStatus, wsConnected ? 60000 : 15000, 60000);
        return () => {
            stopped = true;
            stopPolling();
        };
    }, [wsConnected]);
    return <CityDemandProvider><FormalIntentProvider><CityBootstrapGate><OnpremScenarioProvider>
        <LearningLab/>
    </OnpremScenarioProvider></CityBootstrapGate></FormalIntentProvider></CityDemandProvider>;
}

export default function App() {
    const [route, navigate] = useAppRoute();
    const cityVisited = useRef(false);
    cityVisited.current ||= route.view === null;
    return <div className="city-app-shell">
    <TopNavigation route={route} navigate={navigate}/>
    <div className="obs-stage">
      {cityVisited.current && <div className="obs-city" data-active={route.view === null}>
        <City/>
      </div>}
      {route.view && <ObservabilityWorkspace view={route.view} filters={route.filters} navigate={navigate}/>}
    </div>
  </div>;
}
